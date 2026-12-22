package run

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// flushTimeout bounds one export. It's much longer than anything waits
	// for it, because the SDK drops spans whose export is cancelled, and an
	// export that Cloud Run freezes can continue during the next probe.
	flushTimeout = 30 * time.Second
	// probeFlushWait is how long a probe waits for an export, counted from
	// its start. Like the readiness checks, which run meanwhile, it must fit
	// in the probe's default timeout of 1 second.
	probeFlushWait = readinessTimeout
	// idleFlushWait is how long a response waits for an export.
	idleFlushWait = 2 * time.Second
	// metricSpacing is the least time Cloud Monitoring needs between two
	// points of a time series. It rejects the second one if it's sooner.
	metricSpacing = 5 * time.Second
)

// flushMode says when Serve flushes telemetry, besides the SDK's timers and
// Main's flush at shutdown.
type flushMode int

const (
	flushOnProbe flushMode = iota // during health probes
	flushOnIdle                   // also when the last active request ends
	flushInBatch                  // never
)

// flushModeFromEnvironment reads TELEMETRY_FLUSH.
func flushModeFromEnvironment() (flushMode, error) {
	value := os.Getenv(telemetryFlushVariable)
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "", "probe":
		return flushOnProbe, nil
	case "idle":
		return flushOnIdle, nil
	case "batch":
		return flushInBatch, nil
	}
	return flushOnProbe, fmt.Errorf("run: %s=%q is not probe, idle or batch", telemetryFlushVariable, value)
}

// flusher exports telemetry while Cloud Run gives the instance CPU. With
// request-based billing that's only during requests, probes and shutdown, so
// the SDK's timers stall on an idle instance.
//
// Main puts one in its function's context, where Serve finds it.
type flusher struct {
	spans   func(context.Context) error
	metrics func(context.Context) error
	// metricsExportedAt is when metrics were last exported, by this flusher
	// or by the SDK's timer.
	metricsExportedAt func() time.Time
	whenIdle          bool

	active atomic.Int64 // requests in progress, without probes

	mu                   sync.Mutex
	spansDue, metricsDue bool
	done                 chan struct{} // closed when the running flush ends; nil if none runs
}

type flusherKey struct{}

func contextWithFlusher(ctx context.Context, f *flusher) context.Context {
	return context.WithValue(ctx, flusherKey{}, f)
}

// flusherFromContext returns nil if there's none, for example because
// telemetry is off.
func flusherFromContext(ctx context.Context) *flusher {
	f, _ := ctx.Value(flusherKey{}).(*flusher)
	return f
}

// wrap makes h flush telemetry. It goes outside the tracing middleware,
// because a request's span ends only when that returns.
//
// It doesn't flush while requests are active, since the SDK's timers work
// then, nor while draining, since Main is about to flush.
func (f *flusher) wrap(h http.Handler, draining *atomic.Bool) http.Handler {
	if f == nil {
		return h
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == readinessPath || r.URL.Path == livenessPath {
			start := time.Now()
			var done <-chan struct{}
			if f.active.Load() == 0 && !draining.Load() {
				done = f.flush()
			}
			h.ServeHTTP(w, r)
			// The probe's answer is sent when this returns.
			waitFor(done, probeFlushWait-time.Since(start))
			return
		}

		f.active.Add(1)
		defer func() {
			f.recorded()
			if f.active.Add(-1) == 0 && f.whenIdle && !draining.Load() {
				waitFor(f.flush(), idleFlushWait)
			}
		}()
		h.ServeHTTP(w, r)
	})
}

// recorded notes that there may be telemetry to flush.
func (f *flusher) recorded() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.spansDue, f.metricsDue = true, true
}

// flush exports what's due in the background. It returns a channel that's
// closed when that's done, or nil if nothing is due. If a flush is already
// running, that one also exports what became due since it started.
func (f *flusher) flush() <-chan struct{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.done == nil {
		exports := f.takeDue()
		if len(exports) == 0 {
			return nil
		}
		f.done = make(chan struct{})
		go f.run(exports)
	}
	return f.done
}

func (f *flusher) run(exports []func(context.Context) error) {
	for len(exports) > 0 {
		ctx, cancel := context.WithTimeout(context.Background(), flushTimeout)
		errs := make([]error, len(exports))
		var wg sync.WaitGroup
		for i, export := range exports {
			wg.Go(func() { errs[i] = export(ctx) })
		}
		wg.Wait()
		cancel()
		if err := errors.Join(errs...); err != nil {
			slog.Warn("flushing telemetry", "error", err)
		}

		f.mu.Lock()
		exports = f.takeDue()
		if len(exports) == 0 {
			close(f.done)
			f.done = nil
		}
		f.mu.Unlock()
	}
}

// takeDue returns the exports to make now. Metrics exported too recently stay
// due, for a later probe. The caller holds f.mu.
func (f *flusher) takeDue() []func(context.Context) error {
	var exports []func(context.Context) error
	if f.spansDue {
		f.spansDue = false
		exports = append(exports, f.spans)
	}
	if f.metricsDue && time.Since(f.metricsExportedAt()) >= metricSpacing {
		f.metricsDue = false
		exports = append(exports, f.metrics)
	}
	return exports
}

// waitFor waits until done is closed, for up to limit. It doesn't wait for a
// nil channel.
func waitFor(done <-chan struct{}, limit time.Duration) {
	if done == nil {
		return
	}
	select {
	case <-done:
	case <-time.After(limit):
	}
}
