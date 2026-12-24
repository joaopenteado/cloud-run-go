package run

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// onCloudRun sets up the environment of a Cloud Run service with telemetry
// off and logs captured as JSON.
func onCloudRun(t *testing.T) (stdout *logBuffer, option Option) {
	t.Helper()
	clearEnvironment(t)
	restoreGlobals(t)
	t.Setenv(serviceVariable, "api")
	t.Setenv(revisionVariable, "api-00042-xyz")
	t.Setenv(projectVariable, "test-project")
	t.Setenv(sdkDisabledVariable, "true")
	stdout = new(logBuffer)
	return stdout, func(o *mainOptions) { o.stdout = stdout }
}

func TestRunExitCodes(t *testing.T) {
	for _, test := range []struct {
		name string
		fn   func(context.Context) error
		want int
	}{
		{"success", func(context.Context) error { return nil }, 0},
		{"error", func(context.Context) error { return errors.New("boom") }, 1},
		{"panic", func(context.Context) error { panic("boom") }, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, option := onCloudRun(t)
			if got := run(context.Background(), test.fn, option); got != test.want {
				t.Errorf("run() = %d, want %d", got, test.want)
			}
		})
	}
}

func TestRunLogsErrorsForErrorReporting(t *testing.T) {
	stdout, option := onCloudRun(t)
	run(context.Background(), func(context.Context) error { return errors.New("database unreachable") }, option)

	entry := stdout.find(t, "exiting")
	if entry["message"] != "exiting: database unreachable" || entry["severity"] != "ERROR" {
		t.Errorf("entry = %v, want an ERROR with the error in the message", entry)
	}
	serviceContext, _ := entry["serviceContext"].(map[string]any)
	if serviceContext["service"] != "api" || serviceContext["version"] != "api-00042-xyz" {
		t.Errorf("serviceContext = %v, want service api, version api-00042-xyz", serviceContext)
	}
}

func TestRunLogsPanicsWithStack(t *testing.T) {
	stdout, option := onCloudRun(t)
	run(context.Background(), func(context.Context) error { panic("boom") }, option)

	entry := stdout.find(t, "panic")
	stack, _ := entry["stack_trace"].(string)
	if !strings.HasPrefix(stack, "panic: boom\n\ngoroutine ") || !strings.Contains(stack, "main_test.go") {
		t.Errorf("stack_trace = %q, want a Go panic trace through the test", stack)
	}
	if entry["@type"] != "type.googleapis.com/google.devtools.clouderrorreporting.v1beta1.ReportedErrorEvent" {
		t.Errorf("@type = %v", entry["@type"])
	}
}

func TestRunFailsFastOnBadConfiguration(t *testing.T) {
	for name, environment := range map[string]map[string]string{
		"log level": {logLevelVariable: "loud"},
		"flush":     {telemetryFlushVariable: "per-request"},
		"task":      {jobVariable: "nightly", taskIndexVariable: "five"},
	} {
		t.Run(name, func(t *testing.T) {
			stdout, option := onCloudRun(t)
			for k, v := range environment {
				t.Setenv(k, v)
			}
			called := false
			code := run(context.Background(), func(context.Context) error { called = true; return nil }, option)
			if code != 1 || called {
				t.Errorf("run() = %d, fn called %v; want 1 without calling fn", code, called)
			}
			stdout.find(t, "invalid configuration")
		})
	}
}

func TestRunLocalLogsAreText(t *testing.T) {
	clearEnvironment(t)
	restoreGlobals(t)
	t.Setenv(logLevelVariable, "debug")
	stderr := new(logBuffer)
	run(context.Background(), func(ctx context.Context) error {
		slog.DebugContext(ctx, "hello", "who", "world")
		return nil
	}, func(o *mainOptions) { o.stderr = stderr })
	if got := stderr.String(); !strings.Contains(got, "level=DEBUG msg=hello who=world") {
		t.Errorf("stderr = %q, want a text debug line", got)
	}
}

func TestRunWithLogHandler(t *testing.T) {
	clearEnvironment(t)
	restoreGlobals(t)
	custom := new(logBuffer)
	run(context.Background(), func(ctx context.Context) error {
		slog.InfoContext(ctx, "custom")
		return nil
	}, WithLogHandler(slog.NewJSONHandler(custom, nil)))
	if !strings.Contains(custom.String(), `"msg":"custom"`) {
		t.Errorf("custom handler got %q", custom.String())
	}
}

// telemetryTest sets up a job on Cloud Run with telemetry on, exporting to
// memory.
func telemetryTest(t *testing.T, exporter sdktrace.SpanExporter, reader sdkmetric.Reader) []Option {
	t.Helper()
	clearEnvironment(t)
	restoreGlobals(t)
	t.Setenv(jobVariable, "nightly")
	t.Setenv(executionVariable, "nightly-x7k2p")
	t.Setenv(taskIndexVariable, "2")
	t.Setenv(taskCountVariable, "5")
	t.Setenv(taskAttemptVariable, "1")
	t.Setenv(projectVariable, "test-project")
	t.Setenv(regionVariable, "asia-northeast1")
	instanceValue.value, instanceValue.done = "instance-1", true

	return []Option{
		func(o *mainOptions) {
			o.stdout = new(logBuffer)
			o.spanExporter = exporter
			o.metricReader = reader
		},
		WithMetrics(reader != nil),
	}
}

func TestJobSpan(t *testing.T) {
	exporter := new(recordingExporter)
	options := telemetryTest(t, exporter, nil)

	code := run(context.Background(), func(ctx context.Context) error {
		return errors.New("partial failure")
	}, options...)
	if code != 1 {
		t.Errorf("run() = %d, want 1", code)
	}

	spans := exporter.spans()
	if len(spans) != 1 {
		t.Fatalf("exported %d spans, want 1", len(spans))
	}
	span := spans[0]
	if span.Name != "nightly" {
		t.Errorf("span name = %q, want nightly", span.Name)
	}
	if span.Status.Code != codes.Error {
		t.Errorf("span status = %v, want error", span.Status)
	}
	wantAttributes := []attribute.KeyValue{
		attribute.String("cloud_run.job.execution", "nightly-x7k2p"),
		attribute.Int("cloud_run.job.task.index", 2),
		attribute.Int("cloud_run.job.task.count", 5),
		attribute.Int("cloud_run.job.task.attempt", 1),
	}
	for _, want := range wantAttributes {
		if !slices.Contains(span.Attributes, want) {
			t.Errorf("span lacks attribute %v", want)
		}
	}

	resource := map[string]string{}
	for _, kv := range span.Resource.Attributes() {
		resource[string(kv.Key)] = kv.Value.Emit()
	}
	for key, want := range map[string]string{
		"cloud.provider":      "gcp",
		"cloud.platform":      "gcp_cloud_run",
		"cloud.region":        "asia-northeast1",
		"cloud.account.id":    "test-project",
		"gcp.project_id":      "test-project",
		"service.name":        "nightly",
		"service.instance.id": "instance-1",
	} {
		if resource[key] != want {
			t.Errorf("resource %s = %q, want %q", key, resource[key], want)
		}
	}
}

func TestCustomMetricsOnly(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	options := telemetryTest(t, new(recordingExporter), reader)
	t.Setenv(jobVariable, "")
	t.Setenv(serviceVariable, "api")
	t.Setenv(taskIndexVariable, "")
	t.Setenv(taskCountVariable, "")
	t.Setenv(taskAttemptVariable, "")

	var names []string
	run(context.Background(), func(ctx context.Context) error {
		counter, err := otel.Meter("app").Int64Counter("orders.created")
		if err != nil {
			return err
		}
		counter.Add(ctx, 1)

		// A request through Serve's handler records no metrics of its own.
		var draining atomic.Bool
		h := newHandler(http.NotFoundHandler(), &draining, nil)
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil))

		var data metricdata.ResourceMetrics
		if err := reader.Collect(ctx, &data); err != nil {
			return err
		}
		for _, scope := range data.ScopeMetrics {
			for _, m := range scope.Metrics {
				names = append(names, m.Name)
			}
		}
		return nil
	}, options...)

	if !slices.Equal(names, []string{"orders.created"}) {
		t.Errorf("metrics = %q, want only the custom orders.created", names)
	}
}

func TestTelemetryOffByDefaultLocally(t *testing.T) {
	clearEnvironment(t)
	restoreGlobals(t)
	before := otel.GetTracerProvider()
	run(context.Background(), func(context.Context) error { return nil },
		func(o *mainOptions) { o.stderr = new(logBuffer) })
	if otel.GetTracerProvider() != before {
		t.Error("run installed a tracer provider locally without WithTelemetry(true)")
	}
}

func TestTelemetryEnabled(t *testing.T) {
	yes, no := true, false
	for _, test := range []struct {
		option      *bool
		sdkDisabled string
		onCloudRun  bool
		want        bool
	}{
		{nil, "", true, true},
		{nil, "", false, false},
		{&yes, "", false, true},
		{&no, "", true, false},
		{&yes, "true", true, false},
		{nil, "TRUE", true, false},
		{nil, "false", true, true},
	} {
		t.Setenv(sdkDisabledVariable, test.sdkDisabled)
		o := mainOptions{telemetry: test.option}
		if got := o.telemetryEnabled(test.onCloudRun); got != test.want {
			t.Errorf("option %v, OTEL_SDK_DISABLED=%q, on Cloud Run %v: got %v, want %v",
				test.option != nil && *test.option, test.sdkDisabled, test.onCloudRun, got, test.want)
		}
	}
}

// recordingExporter keeps exported spans after shutdown, unlike
// tracetest.InMemoryExporter.
type recordingExporter struct {
	mu       sync.Mutex
	recorded tracetest.SpanStubs
}

func (e *recordingExporter) ExportSpans(_ context.Context, spans []sdktrace.ReadOnlySpan) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.recorded = append(e.recorded, tracetest.SpanStubsFromReadOnlySpans(spans)...)
	return nil
}

func (*recordingExporter) Shutdown(context.Context) error { return nil }

func (e *recordingExporter) spans() tracetest.SpanStubs {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.recorded
}

// recordingMetricExporter keeps the names of exported metrics.
type recordingMetricExporter struct {
	mu       sync.Mutex
	exported []string
}

func (*recordingMetricExporter) Temporality(kind sdkmetric.InstrumentKind) metricdata.Temporality {
	return sdkmetric.DefaultTemporalitySelector(kind)
}

func (*recordingMetricExporter) Aggregation(kind sdkmetric.InstrumentKind) sdkmetric.Aggregation {
	return sdkmetric.DefaultAggregationSelector(kind)
}

func (e *recordingMetricExporter) Export(_ context.Context, data *metricdata.ResourceMetrics) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			e.exported = append(e.exported, m.Name)
		}
	}
	return nil
}

func (*recordingMetricExporter) ForceFlush(context.Context) error { return nil }
func (*recordingMetricExporter) Shutdown(context.Context) error   { return nil }

func (e *recordingMetricExporter) names() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.exported)
}

// deadlineExporter records the deadline it's given to shut down.
type deadlineExporter struct {
	mu       sync.Mutex
	deadline time.Time
}

func (*deadlineExporter) ExportSpans(context.Context, []sdktrace.ReadOnlySpan) error { return nil }

func (e *deadlineExporter) Shutdown(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.deadline, _ = ctx.Deadline()
	return nil
}

func TestFlushBudget(t *testing.T) {
	for _, test := range []struct {
		name string
		// cancelAt is when the context is cancelled, or 0 for never.
		cancelAt time.Duration
		// returnAt is when fn returns. It returns after cancellation only
		// once the context is done.
		returnAt time.Duration
		want     time.Duration
	}{
		{name: "finished on its own", returnAt: 2 * time.Second, want: 12 * time.Second},
		{name: "after SIGTERM", cancelAt: time.Second, returnAt: 4 * time.Second, want: 11 * time.Second},
		{name: "grace period used up", cancelAt: time.Second, returnAt: 10500 * time.Millisecond, want: 11500 * time.Millisecond},
	} {
		t.Run(test.name, func(t *testing.T) {
			exporter := new(deadlineExporter)
			options := telemetryTest(t, exporter, nil)

			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				if test.cancelAt > 0 {
					time.AfterFunc(test.cancelAt, cancel)
				}
				run(ctx, func(ctx context.Context) error {
					time.Sleep(test.returnAt)
					return nil
				}, options...)

				if got := exporter.deadline.Sub(start); got != test.want {
					t.Errorf("flush deadline = start+%v, want start+%v", got, test.want)
				}
			})
		})
	}
}

// TestOverrunFlush checks that a job still running near the end of the
// shutdown window exports its span and metrics before Cloud Run kills it.
func TestOverrunFlush(t *testing.T) {
	spans := new(recordingExporter)
	metrics := new(recordingMetricExporter)
	synctest.Test(t, func(t *testing.T) {
		// The periodic reader starts a goroutine, so make it in the bubble.
		options := telemetryTest(t, spans, sdkmetric.NewPeriodicReader(metrics))
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		time.AfterFunc(time.Second, cancel)

		run(ctx, func(ctx context.Context) error {
			counter, err := otel.Meter("app").Int64Counter("rows.imported")
			if err != nil {
				return err
			}
			counter.Add(ctx, 1000)

			// 8.4 seconds after the cancellation, nothing has been flushed.
			time.Sleep(9400 * time.Millisecond)
			if got := len(spans.spans()); got != 0 {
				t.Errorf("exported %d spans before the flush was due", got)
			}
			time.Sleep(200 * time.Millisecond)
			synctest.Wait()
			if got := spans.spans(); len(got) != 1 || got[0].Name != "nightly" || len(got[0].Events) != 1 {
				t.Errorf("spans = %v, want the job span with an event", got)
			}
			if got := metrics.names(); len(got) != 0 {
				t.Errorf("metrics = %q before their flush was due", got)
			}
			time.Sleep(500 * time.Millisecond)
			synctest.Wait()
			// Cloud Run would kill the process soon after this.
			if got := metrics.names(); !slices.Equal(got, []string{"rows.imported"}) {
				t.Errorf("metrics = %q, want rows.imported", got)
			}
			return nil
		}, options...)
	})
}

// TestLateFinish checks that a job that succeeds after its span was flushed
// isn't traced as failed, and exports its metrics only once: Cloud Monitoring
// would reject a second export so soon after the first.
func TestLateFinish(t *testing.T) {
	spans := new(recordingExporter)
	metrics := new(recordingMetricExporter)
	synctest.Test(t, func(t *testing.T) {
		options := telemetryTest(t, spans, sdkmetric.NewPeriodicReader(metrics))
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		code := run(ctx, func(ctx context.Context) error {
			counter, err := otel.Meter("app").Int64Counter("rows.imported")
			if err != nil {
				return err
			}
			time.Sleep(8800 * time.Millisecond)
			counter.Add(ctx, 1000)
			return nil
		}, options...)
		if code != 0 {
			t.Errorf("run() = %d, want 0", code)
		}
		if got := spans.spans(); len(got) != 1 || got[0].Status.Code != codes.Unset {
			t.Errorf("spans = %v, want the job span without an error status", got)
		}
		if got := metrics.names(); !slices.Equal(got, []string{"rows.imported"}) {
			t.Errorf("metrics = %q, want rows.imported exported once", got)
		}
	})
}

// TestStopAfterSignal checks how fn's error is reported once the context is
// cancelled.
func TestStopAfterSignal(t *testing.T) {
	cause := errors.New("received terminated")
	for _, test := range []struct {
		name     string
		job      bool
		err      error
		code     int
		severity string
		message  string
	}{
		{"context error", false, context.Canceled, 0, "INFO", "stopped"},
		{"wrapped", false, fmt.Errorf("pulling: %w", context.Canceled), 0, "INFO", "stopped"},
		{"cause", false, fmt.Errorf("pulling: %w", cause), 0, "INFO", "stopped"},
		{"real failure", false, errors.New("boom"), 1, "ERROR", "exiting"},
		{"joined with a real failure", false, errors.Join(context.Canceled, errors.New("boom")), 1, "ERROR", "exiting"},
		{"job", true, context.Canceled, 1, "WARNING", "stopped before finishing"},
		{"job failure", true, errors.New("boom"), 1, "ERROR", "exiting"},
	} {
		t.Run(test.name, func(t *testing.T) {
			stdout, option := onCloudRun(t)
			if test.job {
				t.Setenv(serviceVariable, "")
				t.Setenv(jobVariable, "nightly")
			}
			ctx, cancel := context.WithCancelCause(context.Background())
			code := run(ctx, func(context.Context) error {
				cancel(cause)
				return test.err
			}, option)
			if code != test.code {
				t.Errorf("run() = %d, want %d", code, test.code)
			}
			entry := stdout.find(t, test.message)
			if entry["severity"] != test.severity {
				t.Errorf("severity = %v, want %v", entry["severity"], test.severity)
			}
		})
	}

	t.Run("without a signal", func(t *testing.T) {
		stdout, option := onCloudRun(t)
		code := run(context.Background(), func(context.Context) error { return context.Canceled }, option)
		if code != 1 || stdout.find(t, "exiting")["severity"] != "ERROR" {
			t.Errorf("run() = %d, want 1 and an ERROR: nothing asked the program to stop", code)
		}
	})
}

// TestHelperProcess is the program the signal tests run. It does nothing in
// a normal test run.
func TestHelperProcess(t *testing.T) {
	mode := os.Getenv("RUN_HELPER_PROCESS")
	if mode == "" {
		t.Skip("run by the signal tests")
	}
	switch mode {
	case "serve":
		Main(func(ctx context.Context) error {
			return Serve(ctx, http.NotFoundHandler(), WithDrainTimeout(time.Second))
		})
	case "stuck":
		Main(func(ctx context.Context) error {
			slog.Info("started")
			select {}
		})
	}
}

// startHelper runs TestHelperProcess in a child process and waits for the
// log line starting with ready.
func startHelper(t *testing.T, mode, ready string) (*exec.Cmd, string) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("needs Unix signals")
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestHelperProcess$")
	cmd.Env = append(os.Environ(), "RUN_HELPER_PROCESS="+mode, "PORT=0",
		"K_SERVICE=", "CLOUD_RUN_JOB=", "CLOUD_RUN_WORKER_POOL=", "OTEL_SDK_DISABLED=true")
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Kill() })

	lines := bufio.NewScanner(stderr)
	for lines.Scan() {
		if line := lines.Text(); strings.Contains(line, ready) {
			go func() {
				for lines.Scan() {
				}
			}()
			return cmd, line
		}
	}
	t.Fatalf("helper exited without logging %q", ready)
	return nil, ""
}

func waitExit(t *testing.T, cmd *exec.Cmd) int {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return exit.ExitCode()
		}
		if err != nil {
			t.Fatal(err)
		}
		return 0
	case <-time.After(10 * time.Second):
		t.Fatal("helper didn't exit")
		return -1
	}
}

func TestMainShutsDownOnSIGTERM(t *testing.T) {
	cmd, line := startHelper(t, "serve", "msg=serving")
	_, address, _ := strings.Cut(line, "address=")
	response, err := http.Get(fmt.Sprintf("http://%s/health/live", address))
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != 200 {
		t.Errorf("GET /health/live = %d", response.StatusCode)
	}

	cmd.Process.Signal(syscall.SIGTERM)
	if code := waitExit(t, cmd); code != 0 {
		t.Errorf("exit status = %d, want 0", code)
	}
}

func TestMainExitsOnSecondSignal(t *testing.T) {
	cmd, _ := startHelper(t, "stuck", "msg=started")
	cmd.Process.Signal(syscall.SIGTERM)
	time.Sleep(100 * time.Millisecond)
	cmd.Process.Signal(syscall.SIGTERM)
	if code := waitExit(t, cmd); code != 1 {
		t.Errorf("exit status = %d, want 1", code)
	}
}
