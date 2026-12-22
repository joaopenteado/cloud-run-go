package run

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/penteado-cloud/cloud-run-go/slogcloud"
)

// clearEnvironment unsets every variable the package reads, so tests don't
// depend on the machine running them. Tests that call it can't run in
// parallel.
func clearEnvironment(t *testing.T) {
	t.Helper()
	for _, name := range []string{
		serviceVariable, revisionVariable, poolRevisionVariable, jobVariable,
		executionVariable, taskIndexVariable, taskAttemptVariable,
		taskCountVariable, workerPoolVariable, portVariable, logLevelVariable,
		projectVariable, regionVariable, sdkDisabledVariable, telemetryFlushVariable,
		"GCE_METADATA_HOST",
		"OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_TRACES_SAMPLER", "OTEL_RESOURCE_ATTRIBUTES", "OTEL_SERVICE_NAME",
	} {
		t.Setenv(name, "")
	}
	for _, l := range []*lazy{projectValue, regionValue, instanceValue} {
		l.reset()
		t.Cleanup(l.reset)
	}
}

// restoreGlobals puts back the global logger and OpenTelemetry providers
// that the test changes.
func restoreGlobals(t *testing.T) {
	t.Helper()
	logger := slog.Default()
	tracerProvider := otel.GetTracerProvider()
	meterProvider := otel.GetMeterProvider()
	propagator := otel.GetTextMapPropagator()
	t.Cleanup(func() {
		slog.SetDefault(logger)
		// Setting a provider to its current value makes OpenTelemetry warn.
		if otel.GetTracerProvider() != tracerProvider {
			otel.SetTracerProvider(tracerProvider)
		}
		if otel.GetMeterProvider() != meterProvider {
			otel.SetMeterProvider(meterProvider)
		}
		if otel.GetTextMapPropagator() != propagator {
			otel.SetTextMapPropagator(propagator)
		}
	})
}

// logBuffer collects JSON log lines. It's safe for concurrent use.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// entries parses the log lines.
func (b *logBuffer) entries(t *testing.T) []map[string]any {
	t.Helper()
	var entries []map[string]any
	for line := range strings.Lines(b.String()) {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("log line %q isn't JSON: %v", line, err)
		}
		entries = append(entries, m)
	}
	return entries
}

// find returns the first entry with the message prefix, or fails the test.
func (b *logBuffer) find(t *testing.T, messagePrefix string) map[string]any {
	t.Helper()
	for _, e := range b.entries(t) {
		if m, _ := e["message"].(string); strings.HasPrefix(m, messagePrefix) {
			return e
		}
	}
	t.Fatalf("no log entry with message %q in:\n%s", messagePrefix, b.String())
	return nil
}

// captureLogs sends the default logger to a Cloud Logging JSON handler for
// the test's duration.
func captureLogs(t *testing.T) *logBuffer {
	t.Helper()
	restoreGlobals(t)
	logs := new(logBuffer)
	slog.SetDefault(slog.New(slogcloud.NewHandler(logs, &slogcloud.Options{
		Level: slog.LevelDebug, Project: "test-project", Service: "test",
	})))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	return logs
}

// pipeListener is an in-memory net.Listener. Its connections are net.Pipe
// pairs, which block durably, so servers using it work inside a
// testing/synctest bubble with fake time.
type pipeListener struct {
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func newPipeListener() *pipeListener {
	return &pipeListener{conns: make(chan net.Conn), closed: make(chan struct{})}
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *pipeListener) Addr() net.Addr { return pipeAddr{} }

func (l *pipeListener) dial(ctx context.Context, _, _ string) (net.Conn, error) {
	server, client := net.Pipe()
	select {
	case l.conns <- server:
		return client, nil
	case <-l.closed:
		return nil, errors.New("connection refused")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// client returns an HTTP client that dials l. The test must call
// CloseIdleConnections on its transport before a synctest bubble ends.
func (l *pipeListener) client() (*http.Client, *http.Transport) {
	transport := &http.Transport{DialContext: l.dial}
	return &http.Client{Transport: transport}, transport
}

type pipeAddr struct{}

func (pipeAddr) Network() string { return "pipe" }
func (pipeAddr) String() string  { return "pipe" }

// traceparent builds a W3C traceparent header value.
func traceparent(traceID trace.TraceID, spanID trace.SpanID, sampled bool) string {
	flags := "00"
	if sampled {
		flags = "01"
	}
	return "00-" + traceID.String() + "-" + spanID.String() + "-" + flags
}
