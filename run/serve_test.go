package run

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// startServe runs Serve on an in-memory listener and returns a client for
// it, a function that cancels Serve's context, and a channel with Serve's
// result.
func startServe(t *testing.T, h http.Handler, options ...ServeOption) (*http.Client, context.CancelFunc, <-chan error) {
	t.Helper()
	listener := newPipeListener()
	client, transport := listener.client()
	t.Cleanup(transport.CloseIdleConnections)
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		result <- Serve(ctx, h, append(options, WithListener(listener))...)
	}()
	return client, cancel, result
}

func get(t *testing.T, client *http.Client, method, path string) (int, string) {
	t.Helper()
	request, err := http.NewRequest(method, "http://service"+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer response.Body.Close()
	body, _ := io.ReadAll(response.Body)
	return response.StatusCode, string(body)
}

func TestHealthEndpoints(t *testing.T) {
	clearEnvironment(t)
	captureLogs(t)
	synctest.Test(t, func(t *testing.T) {
		var handled atomic.Int32
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { handled.Add(1) })
		client, cancel, result := startServe(t, h)

		for _, test := range []struct {
			method, path string
			want         int
		}{
			{"GET", "/health/ready", 200},
			{"HEAD", "/health/ready", 200},
			{"GET", "/health/live", 200},
			{"HEAD", "/health/live", 200},
			{"POST", "/health/ready", 405},
			{"DELETE", "/health/live", 405},
		} {
			if got, body := get(t, client, test.method, test.path); got != test.want || body != "" {
				t.Errorf("%s %s = %d %q, want %d with no body", test.method, test.path, got, body, test.want)
			}
		}
		if n := handled.Load(); n != 0 {
			t.Errorf("health requests reached the handler %d times", n)
		}
		if got, _ := get(t, client, "GET", "/other"); got != 200 || handled.Load() != 1 {
			t.Errorf("GET /other = %d, handled %d times; want 200, handled once", got, handled.Load())
		}

		cancel()
		if err := <-result; err != nil {
			t.Errorf("Serve = %v, want nil", err)
		}
	})
}

func TestNilHandlerServesOnlyHealth(t *testing.T) {
	clearEnvironment(t)
	captureLogs(t)
	synctest.Test(t, func(t *testing.T) {
		client, cancel, result := startServe(t, nil)
		if got, _ := get(t, client, "GET", "/health/live"); got != 200 {
			t.Errorf("GET /health/live = %d, want 200", got)
		}
		if got, _ := get(t, client, "GET", "/"); got != 404 {
			t.Errorf("GET / = %d, want 404", got)
		}
		cancel()
		<-result
	})
}

func TestReadinessChecks(t *testing.T) {
	clearEnvironment(t)
	logs := captureLogs(t)
	synctest.Test(t, func(t *testing.T) {
		var databaseDown atomic.Bool
		var calls atomic.Int32
		client, cancel, result := startServe(t, nil,
			WithReadinessCheck("database", func(ctx context.Context) error {
				calls.Add(1)
				if databaseDown.Load() {
					return errors.New("connection refused")
				}
				return nil
			}),
			WithReadinessCheck("cache", func(ctx context.Context) error {
				calls.Add(1)
				return nil
			}),
		)

		if got, _ := get(t, client, "GET", "/health/ready"); got != 200 {
			t.Errorf("ready with passing checks = %d, want 200", got)
		}
		if n := calls.Load(); n != 2 {
			t.Errorf("checks ran %d times, want 2", n)
		}

		databaseDown.Store(true)
		got, body := get(t, client, "GET", "/health/ready")
		if got != 503 || body != "" {
			t.Errorf("ready with a failing check = %d %q, want 503 with no body", got, body)
		}
		entry := logs.find(t, "readiness check failed")
		if entry["severity"] != "WARNING" || !strings.Contains(entry["error"].(string), "database: connection refused") {
			t.Errorf("log entry = %v, want a warning naming the database check", entry)
		}
		if got, _ := get(t, client, "GET", "/health/live"); got != 200 {
			t.Errorf("live with a failing readiness check = %d, want 200", got)
		}

		cancel()
		<-result
	})
}

func TestReadinessTimeout(t *testing.T) {
	clearEnvironment(t)
	logs := captureLogs(t)
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		client, cancel, result := startServe(t, nil,
			// A check that ignores its context.
			WithReadinessCheck("slow", func(context.Context) error {
				<-release
				return nil
			}),
		)
		start := time.Now()
		if got, _ := get(t, client, "GET", "/health/ready"); got != 503 {
			t.Errorf("ready with a stuck check = %d, want 503", got)
		}
		if elapsed := time.Since(start); elapsed != readinessTimeout {
			t.Errorf("probe took %v, want %v", elapsed, readinessTimeout)
		}
		logs.find(t, "readiness checks timed out")
		close(release)
		cancel()
		<-result
	})
}

func TestReadinessFailsWhileDraining(t *testing.T) {
	var draining atomic.Bool
	h := newHandler(nil, &draining, nil)
	probe := func() int {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/health/ready", nil))
		return w.Code
	}
	if got := probe(); got != 200 {
		t.Errorf("ready = %d before draining, want 200", got)
	}
	draining.Store(true)
	if got := probe(); got != 503 {
		t.Errorf("ready = %d while draining, want 503", got)
	}
}

// TestDrain checks that a request in flight when the context is cancelled
// finishes, with its own context still live.
func TestDrain(t *testing.T) {
	clearEnvironment(t)
	captureLogs(t)
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{})
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			close(started)
			time.Sleep(5 * time.Second)
			if err := r.Context().Err(); err != nil {
				t.Errorf("request context ended during the drain: %v", err)
			}
			io.WriteString(w, "done")
		})
		client, cancel, result := startServe(t, h)

		response := make(chan string)
		go func() {
			_, body := get(t, client, "GET", "/slow")
			response <- body
		}()
		<-started
		start := time.Now()
		cancel()

		if body := <-response; body != "done" {
			t.Errorf("response = %q, want done", body)
		}
		if err := <-result; err != nil {
			t.Errorf("Serve = %v, want nil", err)
		}
		// Shutdown polls for idle connections at up to 500 ms intervals.
		if elapsed := time.Since(start); elapsed < 5*time.Second || elapsed > 5500*time.Millisecond {
			t.Errorf("Serve returned %v after cancel, want just after the request's 5s", elapsed)
		}
	})
}

// TestDrainTimeout checks that requests still running at the drain deadline
// see their context cancelled, and Serve returns at the deadline.
func TestDrainTimeout(t *testing.T) {
	clearEnvironment(t)
	logs := captureLogs(t)
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{})
		var cancelledAfter atomic.Int64
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			close(started)
			<-r.Context().Done()
			cancelledAfter.Store(int64(time.Since(start)))
		})
		client, cancel, result := startServe(t, h, WithDrainTimeout(3*time.Second))

		go func() {
			// The connection is closed under the request, so it fails.
			request, _ := http.NewRequest("GET", "http://service/stuck", nil)
			if response, err := client.Do(request); err == nil {
				response.Body.Close()
			}
		}()
		<-started
		start := time.Now()
		cancel()

		if err := <-result; err != nil {
			t.Errorf("Serve = %v, want nil", err)
		}
		if elapsed := time.Since(start); elapsed != 3*time.Second {
			t.Errorf("Serve returned %v after cancel, want the 3s drain timeout", elapsed)
		}
		synctest.Wait()
		if got := time.Duration(cancelledAfter.Load()); got != 3*time.Second {
			t.Errorf("request context cancelled after %v, want 3s", got)
		}
		logs.find(t, "requests still running after the drain timeout")
	})
}

func TestPanicBeforeResponse(t *testing.T) {
	clearEnvironment(t)
	logs := captureLogs(t)
	synctest.Test(t, func(t *testing.T) {
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			panic("boom")
		})
		client, cancel, result := startServe(t, h)
		if got, _ := get(t, client, "POST", "/orders?id=1"); got != 500 {
			t.Errorf("status = %d, want 500", got)
		}
		cancel()
		<-result
	})

	entry := logs.find(t, "panic serving request")
	if entry["severity"] != "ERROR" {
		t.Errorf("severity = %v, want ERROR", entry["severity"])
	}
	stack, _ := entry["stack_trace"].(string)
	if !strings.HasPrefix(stack, "panic: boom\n\ngoroutine ") || !strings.Contains(stack, "serve_test.go") {
		t.Errorf("stack_trace = %q, want a Go panic trace through the test", stack)
	}
	context, _ := entry["context"].(map[string]any)
	request, _ := context["httpRequest"].(map[string]any)
	if request["method"] != "POST" || request["url"] != "http://service/orders?id=1" {
		t.Errorf("context.httpRequest = %v, want the POST request", request)
	}
}

func TestPanicAfterResponseStarted(t *testing.T) {
	clearEnvironment(t)
	logs := captureLogs(t)
	synctest.Test(t, func(t *testing.T) {
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.WriteString(w, "partial")
			w.(http.Flusher).Flush()
			panic("boom")
		})
		client, cancel, result := startServe(t, h)

		response, err := client.Get("http://service/stream")
		if err == nil {
			_, err = io.ReadAll(response.Body)
			response.Body.Close()
		}
		if err == nil {
			t.Error("a response cut short by a panic read as complete")
		}
		cancel()
		<-result
	})
	logs.find(t, "panic serving request")
}

func TestAbortHandlerIsNotLogged(t *testing.T) {
	clearEnvironment(t)
	logs := captureLogs(t)
	synctest.Test(t, func(t *testing.T) {
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			panic(http.ErrAbortHandler)
		})
		client, cancel, result := startServe(t, h)
		if _, err := client.Get("http://service/abort"); err == nil {
			t.Error("an aborted request succeeded")
		}
		cancel()
		<-result
	})
	if strings.Contains(logs.String(), "panic serving request") {
		t.Errorf("http.ErrAbortHandler was logged as a panic:\n%s", logs)
	}
}

func TestTracing(t *testing.T) {
	clearEnvironment(t)
	logs := captureLogs(t)
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(provider)

	parentTrace := trace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	parentSpan := trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8}

	synctest.Test(t, func(t *testing.T) {
		mux := http.NewServeMux()
		mux.HandleFunc("GET /items/{id}", func(w http.ResponseWriter, r *http.Request) {
			if !trace.SpanContextFromContext(r.Context()).IsValid() {
				t.Error("request context has no span")
			}
			// Logged through the default logger, as app code would.
			slog.InfoContext(r.Context(), "handling item")
		})
		client, cancel, result := startServe(t, mux)

		request, _ := http.NewRequest("GET", "http://service/items/42", nil)
		request.Header.Set("traceparent", traceparent(parentTrace, parentSpan, true))
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		get(t, client, "GET", "/health/ready")
		get(t, client, "GET", "/health/live")

		cancel()
		<-result
	})

	spans := recorder.Ended()
	if len(spans) != 1 {
		names := make([]string, len(spans))
		for i, s := range spans {
			names[i] = s.Name()
		}
		t.Fatalf("got spans %q, want one for the request and none for probes", names)
	}
	span := spans[0]
	if span.Name() != "GET /items/{id}" {
		t.Errorf("span name = %q, want the route pattern", span.Name())
	}
	if span.SpanKind() != trace.SpanKindServer {
		t.Errorf("span kind = %v, want server", span.SpanKind())
	}
	if span.SpanContext().TraceID() != parentTrace || span.Parent().SpanID() != parentSpan {
		t.Errorf("span isn't a child of the incoming traceparent")
	}

	entry := logs.find(t, "handling item")
	if want := "projects/test-project/traces/" + parentTrace.String(); entry["logging.googleapis.com/trace"] != want {
		t.Errorf("log trace = %v, want %v", entry["logging.googleapis.com/trace"], want)
	}
	if entry["logging.googleapis.com/spanId"] != span.SpanContext().SpanID().String() {
		t.Errorf("log span ID = %v, want the request span's", entry["logging.googleapis.com/spanId"])
	}
}

func TestH2C(t *testing.T) {
	clearEnvironment(t)
	captureLogs(t)
	synctest.Test(t, func(t *testing.T) {
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.WriteString(w, r.Proto)
		})
		listener := newPipeListener()
		ctx, cancel := context.WithCancel(context.Background())
		result := make(chan error, 1)
		go func() { result <- Serve(ctx, h, WithListener(listener), WithH2C()) }()

		for _, protocol := range []string{"HTTP/1.1", "HTTP/2.0"} {
			transport := &http.Transport{DialContext: listener.dial, Protocols: new(http.Protocols)}
			if protocol == "HTTP/2.0" {
				transport.Protocols.SetUnencryptedHTTP2(true)
			} else {
				transport.Protocols.SetHTTP1(true)
			}
			client := &http.Client{Transport: transport}
			if _, body := get(t, client, "GET", "/"); body != protocol {
				t.Errorf("served %q, want %q", body, protocol)
			}
			transport.CloseIdleConnections()
		}
		cancel()
		<-result
	})
}

func TestWithServer(t *testing.T) {
	clearEnvironment(t)
	captureLogs(t)
	synctest.Test(t, func(t *testing.T) {
		var called bool
		_, cancel, result := startServe(t, nil, WithServer(func(s *http.Server) {
			called = s.ReadHeaderTimeout == readHeaderTimeout && s.Handler != nil
			s.IdleTimeout = time.Minute
		}))
		cancel()
		<-result
		if !called {
			t.Error("WithServer's function wasn't called with the configured server")
		}
	})
}

func TestServeRefusesJobs(t *testing.T) {
	clearEnvironment(t)
	captureLogs(t)
	t.Setenv(jobVariable, "nightly")
	listener := newPipeListener()
	err := Serve(context.Background(), nil, WithListener(listener))
	if err == nil || !strings.Contains(err.Error(), "job nightly") {
		t.Errorf("Serve in a job = %v, want an error naming the job", err)
	}
	if _, err := listener.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Errorf("listener not closed: %v", err)
	}
}

func TestListenAddress(t *testing.T) {
	for _, test := range []struct {
		name        string
		environment map[string]string
		want        string
		wantErr     bool
	}{
		{name: "local default", want: "localhost:8080"},
		{name: "local port", environment: map[string]string{portVariable: "9000"}, want: ":9000"},
		{name: "service", environment: map[string]string{serviceVariable: "api", portVariable: "8080"}, want: ":8080"},
		{name: "sidecar", environment: map[string]string{serviceVariable: "api"}, wantErr: true},
		{name: "worker pool", environment: map[string]string{workerPoolVariable: "pool"}, want: ":8080"},
	} {
		t.Run(test.name, func(t *testing.T) {
			clearEnvironment(t)
			for k, v := range test.environment {
				t.Setenv(k, v)
			}
			got, err := listenAddress()
			if test.wantErr {
				if err == nil {
					t.Errorf("listenAddress() = %q, want an error", got)
				}
				return
			}
			if err != nil || got != test.want {
				t.Errorf("listenAddress() = %q, %v; want %q", got, err, test.want)
			}
		})
	}
}

func TestPanickingReadinessCheck(t *testing.T) {
	clearEnvironment(t)
	logs := captureLogs(t)
	synctest.Test(t, func(t *testing.T) {
		client, cancel, result := startServe(t, nil,
			WithReadinessCheck("broken", func(context.Context) error {
				var m map[string]int
				m["x"] = 1 // panics: assignment to a nil map
				return nil
			}),
			WithReadinessCheck("fine", func(context.Context) error { return nil }),
		)
		if got, _ := get(t, client, "GET", "/health/ready"); got != 503 {
			t.Errorf("ready with a panicking check = %d, want 503", got)
		}
		// The server is still up.
		if got, _ := get(t, client, "GET", "/health/live"); got != 200 {
			t.Errorf("live after a panicking check = %d, want 200", got)
		}
		cancel()
		<-result
	})
	entry := logs.find(t, "panic in readiness check")
	if entry["check"] != "broken" || !strings.HasPrefix(entry["stack_trace"].(string), "panic: assignment to entry in nil map") {
		t.Errorf("entry = %v, want the broken check's panic with its stack", entry)
	}
	if !strings.Contains(logs.find(t, "readiness check failed")["error"].(string), "broken: panic: assignment") {
		t.Error("the failed check isn't reported as a panic")
	}
}

// TestMultipartTempFilesRemoved checks that the temporary files of a parsed
// multipart form are removed after the request, although the handler sees a
// copy of the request.
func TestMultipartTempFilesRemoved(t *testing.T) {
	clearEnvironment(t)
	captureLogs(t)
	temp := t.TempDir()
	t.Setenv("TMPDIR", temp)
	synctest.Test(t, func(t *testing.T) {
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Keep at most 1 KiB in memory, so the file goes to disk.
			if err := r.ParseMultipartForm(1 << 10); err != nil {
				t.Errorf("parsing the form: %v", err)
				return
			}
			entries, _ := os.ReadDir(temp)
			if len(entries) == 0 {
				t.Error("the upload wasn't written to a temporary file; the test checks nothing")
			}
		})
		client, cancel, result := startServe(t, h)

		var body bytes.Buffer
		form := multipart.NewWriter(&body)
		part, _ := form.CreateFormFile("upload", "big.bin")
		part.Write(bytes.Repeat([]byte("x"), 64<<10))
		form.Close()
		response, err := client.Post("http://service/upload", form.FormDataContentType(), &body)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()

		cancel()
		<-result
		synctest.Wait()
	})
	if entries, _ := os.ReadDir(temp); len(entries) != 0 {
		t.Errorf("%d temporary files left behind", len(entries))
	}
}

func TestHijack(t *testing.T) {
	clearEnvironment(t)
	captureLogs(t)
	synctest.Test(t, func(t *testing.T) {
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hijacker, ok := w.(http.Hijacker)
			if !ok {
				t.Error("the response writer isn't an http.Hijacker")
				http.Error(w, "no hijacking", 500)
				return
			}
			conn, buffered, err := hijacker.Hijack()
			if err != nil {
				t.Errorf("Hijack: %v", err)
				return
			}
			defer conn.Close()
			buffered.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\nhello")
			buffered.Flush()
		})
		client, cancel, result := startServe(t, h)

		request, _ := http.NewRequest("GET", "http://service/socket", nil)
		request.Header.Set("Connection", "Upgrade")
		request.Header.Set("Upgrade", "echo")
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusSwitchingProtocols {
			t.Fatalf("status = %d, want 101", response.StatusCode)
		}
		if got, _ := io.ReadAll(response.Body); string(got) != "hello" {
			t.Errorf("read %q over the upgraded connection, want hello", got)
		}
		cancel()
		<-result
	})
}

// TestHijackedHandlersFinish checks that a handler that took over its
// connection is told to stop at shutdown, and gets time to do so.
func TestHijackedHandlersFinish(t *testing.T) {
	for _, test := range []struct {
		name    string
		goodbye time.Duration
		// want is how long Serve takes after the cancellation.
		want     time.Duration
		finished bool
	}{
		{"in time", 2 * time.Second, 2 * time.Second, true},
		{"too slow", time.Minute, defaultDrainTimeout, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			clearEnvironment(t)
			logs := captureLogs(t)
			synctest.Test(t, func(t *testing.T) {
				hijacked := make(chan struct{})
				var finished atomic.Bool
				h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					conn, buffered, err := w.(http.Hijacker).Hijack()
					if err != nil {
						t.Errorf("Hijack: %v", err)
						return
					}
					defer conn.Close()
					buffered.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n")
					buffered.Flush()
					close(hijacked)
					<-r.Context().Done()
					time.Sleep(test.goodbye)
					finished.Store(true)
				})
				client, cancel, result := startServe(t, h)
				request, _ := http.NewRequest("GET", "http://service/socket", nil)
				request.Header.Set("Connection", "Upgrade")
				request.Header.Set("Upgrade", "echo")
				response, err := client.Do(request)
				if err != nil {
					t.Fatal(err)
				}
				defer response.Body.Close()
				<-hijacked

				start := time.Now()
				cancel()
				if err := <-result; err != nil {
					t.Errorf("Serve = %v, want nil", err)
				}
				if elapsed := time.Since(start); elapsed != test.want {
					t.Errorf("Serve returned %v after cancel, want %v", elapsed, test.want)
				}
				if finished.Load() != test.finished {
					t.Errorf("handler finished = %v, want %v", finished.Load(), test.finished)
				}
				if !test.finished {
					logs.find(t, "requests still running after the drain timeout")
				}
				// Let the handler end before the bubble does.
				time.Sleep(test.goodbye)
			})
		})
	}
}
