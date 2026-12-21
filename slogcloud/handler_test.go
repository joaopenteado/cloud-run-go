package slogcloud_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"testing/slogtest"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/penteado-cloud/cloud-run-go/slogcloud"
)

var update = flag.Bool("update", false, "rewrite the golden files in testdata")

func TestSlogContract(t *testing.T) {
	var buf bytes.Buffer
	newHandler := func(*testing.T) slog.Handler {
		buf.Reset()
		return slogcloud.NewHandler(&buf, nil)
	}
	result := func(t *testing.T) map[string]any {
		line := bytes.TrimSpace(buf.Bytes())
		var m map[string]any
		if err := json.Unmarshal(line, &m); err != nil {
			t.Fatalf("invalid JSON %q: %v", line, err)
		}
		// slogtest expects slog's standard keys.
		rename(m, "message", slog.MessageKey)
		rename(m, "severity", slog.LevelKey)
		delete(m, "logging.googleapis.com/sourceLocation")
		return m
	}
	slogtest.Run(t, newHandler, result)
}

func rename(m map[string]any, from, to string) {
	if v, ok := m[from]; ok {
		m[to] = v
		delete(m, from)
	}
}

var (
	traceID = trace.TraceID{0x4b, 0xf9, 0x2f, 0x35, 0x77, 0xb3, 0x4d, 0xa6, 0xa3, 0xce, 0x92, 0x9d, 0x0e, 0x0e, 0x47, 0x36}
	spanID  = trace.SpanID{0x00, 0xf0, 0x67, 0xaa, 0x0b, 0xa9, 0x02, 0xb7}
)

func spanContext(sampled bool) context.Context {
	flags := trace.TraceFlags(0)
	if sampled {
		flags = trace.FlagsSampled
	}
	sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID, TraceFlags: flags, Remote: true})
	return trace.ContextWithSpanContext(context.Background(), sc)
}

// TestGolden checks the exact JSON written for representative records. Run
// with -update to rewrite testdata after an intended change.
func TestGolden(t *testing.T) {
	when := time.Date(2026, 12, 21, 11, 0, 0, 123456789, time.UTC)
	tests := []struct {
		name    string
		options *slogcloud.Options
		log     func(l *slog.Logger)
	}{
		{
			name: "info",
			log: func(l *slog.Logger) {
				l.Info("listening", "address", ":8080", "elapsed", 1500*time.Millisecond)
			},
		},
		{
			name: "levels",
			log: func(l *slog.Logger) {
				l.Debug("not written")
				l.Log(context.Background(), slog.LevelInfo+2, "notice")
				l.Warn("warning")
				l.Log(context.Background(), slog.LevelError+4, "critical")
				l.Log(context.Background(), slog.LevelError+8, "alert")
				l.Log(context.Background(), slog.LevelError+12, "emergency")
			},
		},
		{
			name: "groups",
			log: func(l *slog.Logger) {
				l.With("request", "abc").WithGroup("http").With("method", "GET").
					Info("done", "status", 200, slog.Group("timing", "total", 3), slog.Group("empty"))
			},
		},
		{
			name:    "trace",
			options: &slogcloud.Options{Project: "my-project"},
			log: func(l *slog.Logger) {
				l.InfoContext(spanContext(true), "sampled")
				l.InfoContext(spanContext(false), "not sampled")
			},
		},
		{
			name:    "trace without project",
			options: &slogcloud.Options{},
			log: func(l *slog.Logger) {
				l.InfoContext(spanContext(true), "no project")
			},
		},
		{
			name:    "error reporting",
			options: &slogcloud.Options{Project: "my-project", Service: "api", Version: "api-00042-xyz"},
			log: func(l *slog.Logger) {
				r := httptest.NewRequest("POST", "https://api.example.com/orders?id=7", nil)
				r.Header.Set("User-Agent", "curl/8.0")
				ctx := slogcloud.ContextWithRequest(spanContext(true), r)
				l.ErrorContext(ctx, "saving order", "order", 7, "error", errors.New("connection reset"))
			},
		},
		{
			name:    "error without service",
			options: &slogcloud.Options{},
			log: func(l *slog.Logger) {
				l.Error("failed", "error", errors.New("boom"))
			},
		},
		{
			name:    "stack trace",
			options: &slogcloud.Options{Service: "worker"},
			log: func(l *slog.Logger) {
				stack := "panic: boom\n\ngoroutine 1 [running]:\nmain.main()\n\t/app/main.go:10 +0x1d\n"
				l.WithGroup("g").Error("panic", "panic", "boom", slogcloud.StackTrace(stack))
			},
		},
		{
			name:    "reserved keys",
			options: &slogcloud.Options{Service: "api"},
			log: func(l *slog.Logger) {
				l.With("message", "from With").Error("real message",
					"severity", "DEBUG",
					"context", map[string]string{"user": "1"},
					slog.Group("attributes", "existing", true),
					slog.Group("nested", "message", "fine inside a group"),
				)
			},
		},
		{
			name: "typed nil errors",
			log: func(l *slog.Logger) {
				var nilPointer *panickyError
				l.Info("nil pointer", "error", nilPointer)
				l.Info("panicking error", "error", &panickyError{panics: true})
				l.Info("panicking marshaler", "value", panickyMarshaler{})
			},
		},
		{
			name: "values",
			log: func(l *slog.Logger) {
				l.Info("values",
					"string", "<a href=\"x\">&</a>\n\t\x01",
					"invalid utf8", "\xff",
					"separator", "\u2028",
					"int", -3, "uint", uint64(18446744073709551615),
					"float", 1.5, "nan", float64Value("NaN"),
					"bool", true,
					"time", time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("JST", 9*3600)),
					"nil", nil,
					"map", map[string]int{"a": 1},
					"error", errors.New("first"),
					"second error", errors.New("second"),
					"valuer", valuer{},
				)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			h := slogcloud.NewHandler(&buf, tt.options)
			l := slog.New(fixedTime{h, when})
			tt.log(l)

			got := normalize(buf.Bytes())
			for line := range strings.Lines(string(got)) {
				if !json.Valid([]byte(line)) {
					t.Errorf("invalid JSON line: %s", line)
				}
			}
			path := filepath.Join("testdata", strings.ReplaceAll(tt.name, " ", "_")+".golden")
			if *update {
				if err := os.WriteFile(path, got, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			want, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("%v (run with -update to create it)", err)
			}
			if !bytes.Equal(got, want) {
				t.Errorf("output differs from %s\ngot:\n%s\nwant:\n%s", path, got, want)
			}
		})
	}
}

// normalize replaces the parts of source locations that depend on the
// machine and line numbers, so golden files stay stable.
func normalize(b []byte) []byte {
	b = regexp.MustCompile(`"file":"[^"]*/slogcloud/`).ReplaceAll(b, []byte(`"file":"…/slogcloud/`))
	b = regexp.MustCompile(`"filePath":"[^"]*/slogcloud/`).ReplaceAll(b, []byte(`"filePath":"…/slogcloud/`))
	b = regexp.MustCompile(`"line":"\d+"`).ReplaceAll(b, []byte(`"line":"N"`))
	b = regexp.MustCompile(`"lineNumber":\d+`).ReplaceAll(b, []byte(`"lineNumber":0`))
	return b
}

// fixedTime sets every record's time, so output is reproducible.
type fixedTime struct {
	slog.Handler
	time time.Time
}

func (h fixedTime) Handle(ctx context.Context, r slog.Record) error {
	r.Time = h.time
	return h.Handler.Handle(ctx, r)
}

func (h fixedTime) WithAttrs(attrs []slog.Attr) slog.Handler {
	return fixedTime{h.Handler.WithAttrs(attrs), h.time}
}

func (h fixedTime) WithGroup(name string) slog.Handler {
	return fixedTime{h.Handler.WithGroup(name), h.time}
}

// panickyError's Error method dereferences its receiver, so it panics on a
// nil pointer, and can be told to panic anyway.
type panickyError struct{ panics bool }

func (e *panickyError) Error() string {
	if e.panics {
		panic("Error panicked")
	}
	return "never"
}

type panickyMarshaler struct{}

func (panickyMarshaler) MarshalJSON() ([]byte, error) { panic("MarshalJSON panicked") }

type valuer struct{}

func (valuer) LogValue() slog.Value {
	return slog.GroupValue(slog.String("resolved", "yes"))
}

type float64Value string

func (f float64Value) LogValue() slog.Value {
	if f == "NaN" {
		var zero float64
		return slog.Float64Value(zero / zero)
	}
	return slog.StringValue(string(f))
}

func TestLevel(t *testing.T) {
	var level slog.LevelVar
	level.Set(slog.LevelWarn)
	h := slogcloud.NewHandler(&bytes.Buffer{}, &slogcloud.Options{Level: &level})
	ctx := context.Background()
	if h.Enabled(ctx, slog.LevelInfo) {
		t.Error("INFO enabled at level WARN")
	}
	if !h.Enabled(ctx, slog.LevelWarn) {
		t.Error("WARN disabled at level WARN")
	}
	level.Set(slog.LevelDebug)
	if !h.Enabled(ctx, slog.LevelDebug) {
		t.Error("level change not picked up")
	}
}

func TestContextWithRequest(t *testing.T) {
	r := httptest.NewRequest("GET", "/path?q=1", nil)
	r.Host = "service-abc.a.run.app"
	r.URL.User = nil
	r.Header.Set("X-Forwarded-Proto", "https")
	r.Header.Set("Referer", "https://example.com/")

	var buf bytes.Buffer
	l := slog.New(slogcloud.NewHandler(&buf, nil))
	l.ErrorContext(slogcloud.ContextWithRequest(context.Background(), r), "failed")

	var entry struct {
		Context struct {
			HTTPRequest map[string]string `json:"httpRequest"`
		} `json:"context"`
	}
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"method":   "GET",
		"url":      "https://service-abc.a.run.app/path?q=1",
		"referrer": "https://example.com/",
	}
	got := entry.Context.HTTPRequest
	if len(got) != len(want) {
		t.Errorf("httpRequest = %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("httpRequest[%q] = %q, want %q", k, got[k], v)
		}
	}
}

func TestStackTraceInOtherHandlers(t *testing.T) {
	var buf bytes.Buffer
	slog.New(slog.NewTextHandler(&buf, nil)).Error("panic", slogcloud.StackTrace("trace"))
	if !strings.Contains(buf.String(), "stack_trace=trace") {
		t.Errorf("text handler output %q lacks the stack trace", buf.String())
	}
}

func TestConcurrentWrites(t *testing.T) {
	var buf bytes.Buffer
	l := slog.New(slogcloud.NewHandler(&buf, nil)).With("shared", 1)
	var wg sync.WaitGroup
	for i := range 50 {
		wg.Go(func() {
			l.Info("message", "i", i)
		})
	}
	wg.Wait()
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 50 {
		t.Fatalf("got %d lines, want 50", len(lines))
	}
	for _, line := range lines {
		if !json.Valid([]byte(line)) {
			t.Errorf("invalid JSON line: %s", line)
		}
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("disk full") }

func TestWriteError(t *testing.T) {
	h := slogcloud.NewHandler(failingWriter{}, nil)
	var r slog.Record
	r.Message = "x"
	if err := h.Handle(context.Background(), r); err == nil {
		t.Error("Handle returned no error from a failing writer")
	}
}
