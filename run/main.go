package run

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/penteado-cloud/cloud-run-go/run/internal/telemetry"
	"github.com/penteado-cloud/cloud-run-go/slogcloud"
)

const (
	// shutdownGrace is the time Cloud Run gives between SIGTERM and SIGKILL.
	shutdownGrace = 10 * time.Second
	// minimumFlush is the least time Main spends flushing telemetry, even
	// when the grace period has run out.
	minimumFlush = time.Second
	// overrunSpanFlush is how long after SIGTERM Main flushes spans if fn is
	// still running. It comes after Serve's default drain timeout, and leaves
	// 1.5 seconds before SIGKILL.
	overrunSpanFlush = 8500 * time.Millisecond
	// overrunMetricFlush is the same for metrics. Cloud Monitoring rejects
	// points less than 5 seconds after the last one in their time series, so
	// this flush makes the one after fn returns useless. It therefore waits
	// as long as it can, to leave fn time to return first.
	overrunMetricFlush = shutdownGrace - minimumFlush
	// startupLookupTimeout bounds the metadata lookups at startup.
	startupLookupTimeout = 5 * time.Second
)

const instrumentationName = "github.com/penteado-cloud/cloud-run-go/run"

// Main runs fn as the whole program and exits the process when it returns:
// with status 0 if fn returns nil, and 1 if it returns an error or panics.
// Call it from main, with all the program's setup inside fn.
//
// Before calling fn, Main sets up logging and, on Cloud Run, telemetry, as
// the package documentation describes. It fails at startup, before fn runs,
// if LOG_LEVEL, TELEMETRY_FLUSH or a job's task variables are malformed.
//
// The context passed to fn is cancelled on SIGTERM or interrupt. A second
// signal exits at once with status 1. When fn returns, Main flushes
// telemetry: within Cloud Run's 10-second shutdown window after a signal,
// or for up to 10 seconds when fn finished on its own. If fn is still
// running 8.5 seconds after a signal, Main ends the job span and flushes the
// spans recorded so far, because Cloud Run is about to kill the process. That
// job span has an event saying fn was still running, and no error status,
// because fn may yet succeed. Main flushes metrics the same way after 9
// seconds.
//
// Main doesn't wait for goroutines that fn started: fn must wait for them
// itself, or a shutdown cuts them off. An errgroup does that well.
//
// Returning the context's error after a signal is a normal way to stop, so
// it isn't logged as an error. The status is then 0, except in a job, where
// it's 1 so that Cloud Run retries the unfinished task.
//
// In a Cloud Run job, fn runs inside a span named after the job.
func Main(fn func(ctx context.Context) error, options ...Option) {
	ctx, stop := signalContext()
	code := run(ctx, fn, options...)
	stop()
	os.Exit(code)
}

// signalContext returns a context cancelled by the first SIGTERM or
// interrupt. The second exits the process.
func signalContext() (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(context.Background())
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	done := make(chan struct{})
	go func() {
		select {
		case s := <-signals:
			slog.Info("shutting down", "signal", s.String())
			cancel(fmt.Errorf("received %v", s))
		case <-done:
			return
		}
		select {
		case s := <-signals:
			slog.Warn("exiting without finishing shutdown", "signal", s.String())
			os.Exit(1)
		case <-done:
		}
	}()
	return ctx, func() {
		signal.Stop(signals)
		close(done)
		cancel(nil)
	}
}

// run is Main without signals or exiting, so tests can call it.
func run(ctx context.Context, fn func(ctx context.Context) error, options ...Option) int {
	var o mainOptions
	for _, option := range options {
		option(&o)
	}
	if o.stdout == nil {
		o.stdout = os.Stdout
	}
	if o.stderr == nil {
		o.stderr = os.Stderr
	}

	// Remember when shutdown began, to fit the flush into what's left of
	// Cloud Run's grace period.
	var cancelledAt atomic.Pointer[time.Time]
	stopWatching := context.AfterFunc(ctx, func() {
		now := time.Now()
		cancelledAt.Store(&now)
	})
	defer stopWatching()

	onCloudRun := OnCloudRun()
	telemetryOn := o.telemetryEnabled(onCloudRun)
	metricsOn := o.metrics == nil || *o.metrics

	var instance instanceDetails
	if onCloudRun || telemetryOn {
		instance = lookUpInstance(ctx, telemetryOn)
	}

	level, levelErr := logLevel()
	handler := o.logger
	if handler == nil {
		if onCloudRun {
			handler = slogcloud.NewHandler(o.stdout, &slogcloud.Options{
				Level:   level,
				Project: instance.project,
				Service: serviceName(),
				Version: Revision(),
			})
		} else {
			handler = slog.NewTextHandler(o.stderr, &slog.HandlerOptions{Level: level})
		}
	}
	logger := slog.New(handler)
	slog.SetDefault(logger)

	if levelErr != nil {
		logger.ErrorContext(ctx, "invalid configuration", "error", levelErr)
		return 1
	}
	if _, err := taskFromEnvironment(); err != nil {
		logger.ErrorContext(ctx, "invalid configuration", "error", err)
		return 1
	}
	flushing, err := flushModeFromEnvironment()
	if err != nil {
		logger.ErrorContext(ctx, "invalid configuration", "error", err)
		return 1
	}
	for _, err := range instance.errors {
		logger.WarnContext(ctx, "metadata lookup failed", "error", err)
	}

	// Always propagate trace context, even with telemetry off, so that logs
	// still carry the trace ID Cloud Run sends with each request.
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{}, propagation.Baggage{},
	))
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		logger.Warn("opentelemetry", "error", err)
	}))

	nothing := func(context.Context) error { return nil }
	flushSpans, flushMetrics, shutdownTelemetry := nothing, nothing, nothing
	if telemetryOn {
		t, err := telemetry.Setup(ctx, telemetry.Config{
			Project:        instance.project,
			Region:         instance.region,
			InstanceID:     instance.id,
			ServiceName:    serviceName(),
			ServiceVersion: buildVersion(),
			OnCloudRun:     onCloudRun,
			Metrics:        metricsOn,
			SpanExporter:   o.spanExporter,
			MetricExporter: o.metricExporter,
			MetricReader:   o.metricReader,
		})
		if err != nil {
			// Telemetry is worth having but not worth failing over.
			logger.ErrorContext(ctx, "telemetry is off", "error", err)
		} else {
			flushSpans, flushMetrics, shutdownTelemetry = t.FlushSpans, t.FlushMetrics, t.Shutdown
			if flushing != flushInBatch {
				ctx = contextWithFlusher(ctx, &flusher{
					spans:             t.FlushSpans,
					metrics:           t.FlushMetrics,
					metricsExportedAt: t.MetricsExportedAt,
					whenIdle:          flushing == flushOnIdle,
				})
			}
		}
	}

	var span trace.Span
	if job := Job(); job != "" {
		task := Task()
		ctx, span = otel.Tracer(instrumentationName).Start(ctx, job,
			trace.WithSpanKind(trace.SpanKindInternal),
			trace.WithAttributes(
				attribute.String("cloud_run.job.execution", Execution()),
				attribute.Int("cloud_run.job.task.index", task.Index),
				attribute.Int("cloud_run.job.task.count", task.Count),
				attribute.Int("cloud_run.job.task.attempt", task.Attempt),
			),
		)
	}

	// shutdownStart is when the context was cancelled. Call it only once it
	// has been.
	shutdownStart := func() time.Time {
		if t := cancelledAt.Load(); t != nil {
			return *t
		}
		return time.Now()
	}

	returned := make(chan struct{})
	// onOverrun calls flush if fn is still running this long after the
	// context was cancelled.
	onOverrun := func(after time.Duration, flush func(context.Context) error) {
		select {
		case <-returned:
			return
		case <-ctx.Done():
		}
		start := shutdownStart()
		select {
		case <-returned:
			return
		case <-time.After(time.Until(start.Add(after))):
		}
		flushCtx, cancel := context.WithDeadline(context.WithoutCancel(ctx), start.Add(shutdownGrace))
		defer cancel()
		if err := flush(flushCtx); err != nil {
			logger.WarnContext(ctx, "flushing telemetry", "error", err)
		}
	}
	go onOverrun(overrunSpanFlush, func(flushCtx context.Context) error {
		logger.WarnContext(ctx, "still running after the shutdown signal, flushing telemetry now", "elapsed", time.Since(shutdownStart()))
		if span != nil {
			// A span is exported only once it ends, and can't change after
			// that. fn may still succeed, so don't call it an error.
			span.AddEvent("still running near the end of Cloud Run's shutdown window")
			span.End()
		}
		return flushSpans(flushCtx)
	})
	go onOverrun(overrunMetricFlush, flushMetrics)

	err = call(ctx, fn)
	close(returned)

	code := 0
	if err != nil {
		var p *panicError
		switch {
		case errors.As(err, &p):
			code = 1
			logger.ErrorContext(ctx, "panic", "panic", p.value, slogcloud.StackTrace(p.trace()))
		case ctx.Err() == nil || !onlyCancellation(err, context.Cause(ctx)):
			code = 1
			logger.ErrorContext(ctx, "exiting", "error", err)
		case Job() != "":
			// The task didn't finish, so let Cloud Run retry it.
			code = 1
			logger.WarnContext(ctx, "stopped before finishing", "error", err)
		default:
			logger.InfoContext(ctx, "stopped", "error", err)
		}
		if span != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
	}
	if span != nil {
		span.End()
	}

	budget := shutdownGrace
	if t := cancelledAt.Load(); t != nil {
		budget = max(shutdownGrace-time.Since(*t), minimumFlush)
	}
	flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), budget)
	defer cancel()
	if err := shutdownTelemetry(flushCtx); err != nil {
		logger.WarnContext(ctx, "flushing telemetry", "error", err)
	}
	return code
}

// onlyCancellation reports whether err says no more than that the context
// was cancelled, with cause. An error that also holds a real failure, such as
// one from [errors.Join], doesn't count.
func onlyCancellation(err, cause error) bool {
	switch e := err.(type) {
	case interface{ Unwrap() []error }:
		errs := e.Unwrap()
		for _, err := range errs {
			if !onlyCancellation(err, cause) {
				return false
			}
		}
		return len(errs) > 0
	case interface{ Unwrap() error }:
		if inner := e.Unwrap(); inner != nil {
			return onlyCancellation(inner, cause)
		}
	}
	return errors.Is(err, context.Canceled) || errors.Is(err, cause)
}

func (o *mainOptions) telemetryEnabled(onCloudRun bool) bool {
	if strings.EqualFold(strings.TrimSpace(os.Getenv(sdkDisabledVariable)), "true") {
		return false
	}
	if o.telemetry != nil {
		return *o.telemetry
	}
	return onCloudRun
}

type panicError struct {
	value any
	stack []byte
}

func (p *panicError) Error() string { return fmt.Sprintf("panic: %v", p.value) }

// trace formats the panic as a crashing Go program would print it, which is
// the format Error Reporting recognises.
func (p *panicError) trace() string {
	return fmt.Sprintf("panic: %v\n\n%s", p.value, p.stack)
}

// call runs fn, turning a panic into a *panicError.
func call(ctx context.Context, fn func(context.Context) error) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = &panicError{value: v, stack: debug.Stack()}
		}
	}()
	return fn(ctx)
}

type instanceDetails struct {
	project, region, id string
	errors              []error
}

// lookUpInstance fetches, in parallel, the project and, for telemetry, the
// region and instance ID.
func lookUpInstance(ctx context.Context, forTelemetry bool) instanceDetails {
	ctx, cancel := context.WithTimeout(ctx, startupLookupTimeout)
	defer cancel()

	var (
		d  instanceDetails
		mu sync.Mutex
		wg sync.WaitGroup
	)
	lookUp := func(what string, into *string, fetch func(context.Context) (string, error)) {
		wg.Go(func() {
			value, err := fetch(ctx)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				d.errors = append(d.errors, fmt.Errorf("%s: %w", what, err))
				return
			}
			*into = value
		})
	}
	lookUp("project", &d.project, Project)
	if forTelemetry {
		lookUp("region", &d.region, Region)
		lookUp("instance ID", &d.id, instanceID)
	}
	wg.Wait()

	if forTelemetry && d.id == "" {
		// Metric points need an instance, so use the host name rather than
		// lose them, for example when running locally against a collector.
		if host, err := os.Hostname(); err == nil {
			d.id = host
		}
	}
	return d
}

// serviceName names the program for logs and telemetry: the Cloud Run
// service, job or worker pool, or the executable's name.
func serviceName() string {
	for _, name := range []string{Service(), Job(), WorkerPool()} {
		if name != "" {
			return name
		}
	}
	if len(os.Args) > 0 {
		return filepath.Base(os.Args[0])
	}
	return ""
}

// buildVersion returns the main module's version, or its VCS revision for a
// development build.
func buildVersion() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return ""
	}
	if v := info.Main.Version; v != "" && v != "(devel)" {
		return v
	}
	for _, setting := range info.Settings {
		if setting.Key == "vcs.revision" {
			return setting.Value
		}
	}
	return ""
}

// logLevel reads LOG_LEVEL: a slog level name such as debug, info, warn or
// error, optionally with an offset such as info+2. WARNING is accepted for
// WARN, as Cloud Logging spells it.
func logLevel() (slog.Level, error) {
	value := strings.TrimSpace(os.Getenv(logLevelVariable))
	if value == "" {
		return slog.LevelInfo, nil
	}
	normalized := value
	if strings.HasPrefix(strings.ToUpper(normalized), "WARNING") {
		normalized = "WARN" + normalized[len("WARNING"):]
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(normalized)); err != nil {
		return slog.LevelInfo, fmt.Errorf("run: %s=%q is not a log level", logLevelVariable, value)
	}
	return level, nil
}
