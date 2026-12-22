package run

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// Option configures [Main].
type Option func(*mainOptions)

type mainOptions struct {
	telemetry *bool
	metrics   *bool
	logger    slog.Handler

	// Set by tests.
	stdout, stderr io.Writer
	spanExporter   sdktrace.SpanExporter
	metricExporter sdkmetric.Exporter
	metricReader   sdkmetric.Reader
}

// WithTelemetry turns trace and metric export on or off. By default it's on
// on Cloud Run and off elsewhere, and OTEL_SDK_DISABLED=true turns it off
// even when enabled here.
//
// To turn it on locally, either point OTEL_EXPORTER_OTLP_ENDPOINT at a
// collector, or use Google's endpoint with Application Default Credentials.
// With user credentials from `gcloud auth application-default login`,
// Google also needs a quota project: set it with `gcloud auth
// application-default set-quota-project` or GOOGLE_CLOUD_QUOTA_PROJECT.
func WithTelemetry(enabled bool) Option {
	return func(o *mainOptions) { o.telemetry = &enabled }
}

// WithMetrics turns the OpenTelemetry meter provider on or off while
// telemetry is on. It's on by default, and only exports instruments that the
// program creates itself: request metrics already come free from Cloud Run.
func WithMetrics(enabled bool) Option {
	return func(o *mainOptions) { o.metrics = &enabled }
}

// WithLogger replaces the default log handler, which writes Cloud Logging
// JSON on Cloud Run and text locally, at the level in LOG_LEVEL. Main still
// installs it with [slog.SetDefault].
func WithLogger(h slog.Handler) Option {
	return func(o *mainOptions) { o.logger = h }
}

// ServeOption configures [Serve].
type ServeOption func(*serveOptions)

type serveOptions struct {
	checks       []readinessCheck
	drainTimeout time.Duration
	listener     net.Listener
	server       []func(*http.Server)
	h2c          bool
}

type readinessCheck struct {
	name  string
	check func(ctx context.Context) error
}

// WithReadinessCheck adds a check to the readiness endpoint, /health/ready.
// All checks run in parallel for each probe, under one deadline of 800
// milliseconds, and the probe fails if any check returns an error or runs
// out of time. The check's name and error go to the log; the probe's
// response says only that it failed.
//
// Check what the instance needs to serve, such as a database connection.
// Liveness, at /health/live, never runs checks, because a failed liveness
// probe restarts the instance.
func WithReadinessCheck(name string, check func(ctx context.Context) error) ServeOption {
	return func(o *serveOptions) {
		o.checks = append(o.checks, readinessCheck{name: name, check: check})
	}
}

// WithDrainTimeout sets how long Serve waits for requests in flight to
// finish after the context is cancelled. The default is 8 seconds, which
// leaves 2 of the 10 seconds between Cloud Run's SIGTERM and SIGKILL for
// flushing telemetry.
func WithDrainTimeout(d time.Duration) ServeOption {
	return func(o *serveOptions) { o.drainTimeout = d }
}

// WithListener makes Serve accept connections on l instead of listening on
// PORT. Serve closes l when it returns.
func WithListener(l net.Listener) ServeOption {
	return func(o *serveOptions) { o.listener = l }
}

// WithServer lets fn change the [http.Server] before it starts, for any
// setting without an option of its own. Serve sets Handler, BaseContext and
// ReadHeaderTimeout before calling fn; changing Handler or BaseContext
// breaks health checks and draining.
func WithServer(fn func(*http.Server)) ServeOption {
	return func(o *serveOptions) { o.server = append(o.server, fn) }
}

// WithH2C accepts HTTP/2 without TLS (h2c) as well as HTTP/1, for services
// deployed with end-to-end HTTP/2. Cloud Run's health probes still use
// HTTP/1.
func WithH2C() ServeOption {
	return func(o *serveOptions) { o.h2c = true }
}
