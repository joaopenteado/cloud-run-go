package run

import (
	"context"
	"io"
	"net/http"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// slowSpans takes delay to export spans, unless its context ends first.
type slowSpans struct {
	recordingExporter
	delay time.Duration
}

func (e *slowSpans) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(e.delay):
	}
	return e.recordingExporter.ExportSpans(ctx, spans)
}

// metricTimes records when metrics were exported, since the test's start.
type metricTimes struct {
	recordingMetricExporter
	start time.Time
	times []time.Duration
}

func (e *metricTimes) Export(ctx context.Context, data *metricdata.ResourceMetrics) error {
	e.mu.Lock()
	e.times = append(e.times, time.Since(e.start))
	e.mu.Unlock()
	return e.recordingMetricExporter.Export(ctx, data)
}

func (e *metricTimes) exports() []time.Duration {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.times)
}

// flushService is a service with telemetry on. GET / counts a request, and
// GET /stream lasts 3 seconds.
type flushService struct {
	client  *http.Client
	spans   *slowSpans
	metrics *metricTimes
	start   time.Time
}

func (s *flushService) spanCount() int { return len(s.spans.spans()) }

// get requests path and returns how long the response took.
func (s *flushService) get(t *testing.T, path string) time.Duration {
	t.Helper()
	start := time.Now()
	if got, _ := get(t, s.client, "GET", path); got != 200 {
		t.Errorf("GET %s = %d, want 200", path, got)
	}
	return time.Since(start)
}

// testFlush runs test against a service, through the real SDK and run. Time
// is fake, so an export that has happened without any time passing wasn't
// made by one of the SDK's timers.
func testFlush(t *testing.T, mode string, exportDelay time.Duration, test func(*testing.T, *flushService)) {
	clearEnvironment(t)
	restoreGlobals(t)
	t.Setenv(serviceVariable, "api")
	t.Setenv(projectVariable, "test-project")
	t.Setenv(regionVariable, "asia-northeast1")
	t.Setenv(telemetryFlushVariable, mode)
	// Keep the SDK's 5-second span timer out of the way. During a slow export
	// it would wait for a mutex, which stops synctest's clock.
	t.Setenv("OTEL_BSP_SCHEDULE_DELAY", "600000")
	instanceValue.value, instanceValue.done = "instance-1", true

	synctest.Test(t, func(t *testing.T) {
		s := &flushService{
			spans:   &slowSpans{delay: exportDelay},
			metrics: &metricTimes{start: time.Now()},
			start:   time.Now(),
		}
		listener := newPipeListener()
		client, transport := listener.client()
		defer transport.CloseIdleConnections()
		s.client = client

		ctx, cancel := context.WithCancel(context.Background())
		result := make(chan int, 1)
		go func() {
			result <- run(ctx, func(ctx context.Context) error {
				counter, err := otel.Meter("app").Int64Counter("requests")
				if err != nil {
					return err
				}
				mux := http.NewServeMux()
				mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
					counter.Add(r.Context(), 1)
					io.WriteString(w, "ok")
				})
				mux.HandleFunc("GET /stream", func(http.ResponseWriter, *http.Request) {
					time.Sleep(3 * time.Second)
				})
				return Serve(ctx, mux, WithListener(listener))
			}, func(o *mainOptions) {
				o.stdout = new(logBuffer)
				o.spanExporter = s.spans
				o.metricExporter = s.metrics
			})
		}()
		synctest.Wait()

		test(t, s)
		cancel()
		if code := <-result; code != 0 {
			t.Errorf("run() = %d, want 0", code)
		}
	})
}

func TestFlushOnProbe(t *testing.T) {
	for _, path := range []string{livenessPath, readinessPath} {
		t.Run(path, func(t *testing.T) {
			testFlush(t, "", 0, func(t *testing.T, s *flushService) {
				s.get(t, "/")
				synctest.Wait()
				if got := s.spanCount(); got != 0 {
					t.Errorf("exported %d spans before the probe", got)
				}
				s.get(t, path)
				if elapsed := time.Since(s.start); elapsed != 0 {
					t.Fatalf("%v passed, so a timer may have exported", elapsed)
				}
				if got := s.spanCount(); got != 1 {
					t.Errorf("exported %d spans by the end of the probe, want 1", got)
				}
				if got := s.metrics.exports(); len(got) != 1 {
					t.Errorf("exported metrics at %v, want once", got)
				}

				// With nothing new, a later probe has nothing to flush.
				time.Sleep(10 * time.Second)
				s.get(t, path)
				if got := s.metrics.exports(); len(got) != 1 {
					t.Errorf("exported metrics at %v, want once", got)
				}
			})
		})
	}
}

// TestSlowFlushOnProbe checks that a slow export doesn't fail a probe, which
// could restart the instance, and isn't cancelled when the probe answers.
func TestSlowFlushOnProbe(t *testing.T) {
	testFlush(t, "probe", 12*time.Second, func(t *testing.T, s *flushService) {
		s.get(t, "/")
		if got := s.get(t, livenessPath); got != probeFlushWait {
			t.Errorf("the probe took %v, want %v", got, probeFlushWait)
		}
		time.Sleep(9200 * time.Millisecond)
		if got := s.get(t, livenessPath); got != probeFlushWait {
			t.Errorf("the second probe took %v, want %v", got, probeFlushWait)
		}
		time.Sleep(2 * time.Second)
		if got := s.spanCount(); got != 1 {
			t.Errorf("exported %d spans, want 1", got)
		}
	})
}

func TestFlushOnIdle(t *testing.T) {
	testFlush(t, "idle", 100*time.Millisecond, func(t *testing.T, s *flushService) {
		if got := s.get(t, "/"); got != 100*time.Millisecond {
			t.Errorf("the response took %v, want the export's 100ms", got)
		}
		if got := s.spanCount(); got != 1 {
			t.Errorf("exported %d spans by the end of the response, want 1", got)
		}
	})
}

func TestSlowFlushOnIdle(t *testing.T) {
	// Shorter than the shutdown window, so that Main can wait for it.
	testFlush(t, "idle", 6*time.Second, func(t *testing.T, s *flushService) {
		if got := s.get(t, "/"); got != idleFlushWait {
			t.Errorf("the response took %v, want at most %v", got, idleFlushWait)
		}
	})
}

// TestIdleFlushWaitsForLastRequest checks that only the request that leaves
// the instance idle pays for the flush.
func TestIdleFlushWaitsForLastRequest(t *testing.T) {
	testFlush(t, "idle", 100*time.Millisecond, func(t *testing.T, s *flushService) {
		stream := make(chan time.Duration)
		go func() { stream <- s.get(t, "/stream") }()
		synctest.Wait()
		if got := s.get(t, "/"); got != 0 {
			t.Errorf("the response took %v during another request, want no wait", got)
		}
		s.get(t, livenessPath)
		if got := s.spanCount(); got != 0 {
			t.Errorf("a probe exported %d spans during a request, want 0", got)
		}
		if got := <-stream; got != 3100*time.Millisecond {
			t.Errorf("the last response took %v, want 3s and the export's 100ms", got)
		}
		if got := s.spanCount(); got != 2 {
			t.Errorf("exported %d spans, want both requests'", got)
		}
	})
}

// TestMetricSpacing checks that metrics are never exported within 5 seconds
// of the last export, which Cloud Monitoring rejects, but aren't forgotten.
func TestMetricSpacing(t *testing.T) {
	testFlush(t, "idle", 0, func(t *testing.T, s *flushService) {
		s.get(t, "/") // At 0s, exports metrics.
		time.Sleep(2 * time.Second)
		s.get(t, "/") // Too soon.
		time.Sleep(4 * time.Second)
		s.get(t, livenessPath) // At 6s, exports the second request's.

		// The SDK's own timer counts too. It restarts with each flush, so it
		// fires at 66s.
		time.Sleep(61 * time.Second)
		s.get(t, "/") // At 67s, too soon.
		time.Sleep(4 * time.Second)
		s.get(t, livenessPath) // At 71s.

		want := []time.Duration{0, 6 * time.Second, 66 * time.Second, 71 * time.Second}
		if got := s.metrics.exports(); !slices.Equal(got, want) {
			t.Errorf("exported metrics at %v, want %v", got, want)
		}
		if got := s.spanCount(); got != 3 {
			t.Errorf("exported %d spans, want 3", got)
		}
		time.Sleep(metricSpacing) // Before the flush at shutdown.
	})
}

func TestFlushInBatch(t *testing.T) {
	testFlush(t, "batch", 0, func(t *testing.T, s *flushService) {
		s.get(t, "/")
		s.get(t, livenessPath)
		synctest.Wait()
		if spans, metrics := s.spanCount(), s.metrics.exports(); spans != 0 || len(metrics) != 0 {
			t.Errorf("exported %d spans, and metrics at %v; want only the SDK's timers to export", spans, metrics)
		}
	})
}

// TestNoIdleFlushWhileDraining checks that the last request during a shutdown
// leaves the flush to Main: a second one straight after would be rejected.
func TestNoIdleFlushWhileDraining(t *testing.T) {
	var s *flushService
	stream := make(chan time.Duration, 1)
	testFlush(t, "idle", 0, func(t *testing.T, service *flushService) {
		s = service
		s.get(t, "/")
		time.Sleep(10 * time.Second)
		go func() { stream <- s.get(t, "/stream") }()
		synctest.Wait()
		// testFlush cancels the context now, 3 seconds before the end.
	})
	if got := s.metrics.exports(); len(got) != 2 {
		t.Errorf("exported metrics at %v, want one flush at 0s and Main's", got)
	}
	if got := s.spanCount(); got != 2 {
		t.Errorf("exported %d spans, want 2", got)
	}
}

// TestServeWithoutFlusher checks that Serve works in a program without Main.
func TestServeWithoutFlusher(t *testing.T) {
	if f := flusherFromContext(context.Background()); f != nil {
		t.Errorf("flusher = %v, want nil", f)
	}
}
