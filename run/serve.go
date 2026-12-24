package run

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/penteado-cloud/cloud-run-go/slogcloud"
)

const (
	defaultDrainTimeout = 8 * time.Second
	readHeaderTimeout   = 10 * time.Second
	readinessTimeout    = 800 * time.Millisecond

	readinessPath = "/health/ready"
	livenessPath  = "/health/live"
)

// Serve serves HTTP with h until ctx is cancelled, then stops accepting
// connections and waits for requests in flight to finish, for up to 8
// seconds (see [WithDrainTimeout]). It returns nil after a shutdown, or the
// error that stopped the server.
//
// It listens on all interfaces at PORT. If PORT isn't set, it listens on port
// 8080, only on localhost unless it's on Cloud Run. A Cloud Run service sets PORT only for
// its ingress container, so in a sidecar Serve fails rather than guess. In
// a job, which shouldn't listen, Serve fails too.
//
// It accepts both HTTP/1 and HTTP/2 without TLS (h2c), so a service works
// whether or not it's deployed with end-to-end HTTP/2.
//
// Serve answers Cloud Run's probes at /health/ready, for startup and
// readiness probes, and /health/live, for liveness probes. Those requests
// never reach h and aren't traced. Point both the startup and readiness
// probes at /health/ready.
//
// When the context comes from [Main], Serve also exports telemetry during
// those probes, and before the last active request ends if TELEMETRY_FLUSH is
// idle. The package documentation explains why.
//
// A nil h serves only the probes, for a worker pool. Run the worker beside
// Serve in an errgroup and wait for both: with no requests to drain, Serve
// returns as soon as ctx is cancelled, and Main exits when its function
// returns.
//
// Every other request gets a server span, joined to the trace Cloud Run
// starts, and a context that slog handlers use to correlate logs with the
// request. A panic in h is logged with its stack and answered with status
// 500, or ends the connection if the response has started.
//
// Request contexts aren't cancelled when ctx is: they're cancelled when
// draining ends, so requests in flight can finish. Hijacked connections, such
// as WebSockets, never finish by themselves, so once all other requests have
// ended, Serve cancels their contexts and gives their handlers the rest of
// the drain timeout to return.
func Serve(ctx context.Context, h http.Handler, options ...ServeOption) error {
	o := serveOptions{drainTimeout: defaultDrainTimeout}
	for _, option := range options {
		option(&o)
	}

	if job := Job(); job != "" {
		if o.listener != nil {
			o.listener.Close()
		}
		return fmt.Errorf("run: Serve called in Cloud Run job %s, which can't receive requests", job)
	}

	listener := o.listener
	if listener == nil {
		address, err := listenAddress()
		if err != nil {
			return err
		}
		listener, err = net.Listen("tcp", address)
		if err != nil {
			return fmt.Errorf("run: %w", err)
		}
	}

	var draining atomic.Bool
	requestContext, cancelRequests := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelRequests()

	// http.Server doesn't track hijacked connections, so count handlers.
	var handlers sync.WaitGroup
	handler := flusherFromContext(ctx).wrap(newHandler(h, &draining, o.checks), &draining)

	// The probes use HTTP/1 even in a service with end-to-end HTTP/2.
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)

	server := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.Add(1)
			defer handlers.Done()
			handler.ServeHTTP(w, r)
		}),
		ReadHeaderTimeout: readHeaderTimeout,
		BaseContext:       func(net.Listener) context.Context { return requestContext },
		Protocols:         protocols,
	}
	for _, fn := range o.server {
		fn(server)
	}

	serveErr := make(chan error, 1)
	go func() { serveErr <- server.Serve(listener) }()
	slog.InfoContext(ctx, "serving", "address", listener.Addr().String())

	select {
	case err := <-serveErr:
		return fmt.Errorf("run: %w", err)
	case <-ctx.Done():
	}

	draining.Store(true)
	drainCtx, cancelDrain := context.WithTimeout(context.WithoutCancel(ctx), o.drainTimeout)
	defer cancelDrain()
	err := server.Shutdown(drainCtx)
	// Cancel requests still running, then close their connections. If Shutdown
	// succeeded, the only handlers left are those of hijacked connections.
	cancelRequests()
	if err == nil {
		finished := make(chan struct{})
		go func() {
			handlers.Wait()
			close(finished)
		}()
		select {
		case <-finished:
		case <-drainCtx.Done():
			err = drainCtx.Err()
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		slog.WarnContext(ctx, "requests still running after the drain timeout", "timeout", o.drainTimeout)
		err = server.Close()
	}
	<-serveErr
	if err != nil {
		return fmt.Errorf("run: %w", err)
	}
	return nil
}

func listenAddress() (string, error) {
	port := os.Getenv(portVariable)
	// Listen on all interfaces, as Cloud Run needs, and so does a container
	// run locally with `docker run -e PORT=8080 -p 8080:8080`.
	host := ""
	if port == "" {
		if Service() != "" {
			return "", fmt.Errorf("run: %s isn't set; in a Cloud Run service, only the ingress container gets a port", portVariable)
		}
		port = "8080"
		if !OnCloudRun() {
			// Avoids a firewall prompt for every new binary.
			host = "localhost"
		}
	}
	return net.JoinHostPort(host, port), nil
}

// newHandler routes the probe paths to the health handlers and everything
// else through tracing and panic recovery to h.
func newHandler(h http.Handler, draining *atomic.Bool, checks []readinessCheck) http.Handler {
	if h == nil {
		h = http.NotFoundHandler()
	}
	traced := otelhttp.NewHandler(
		recoverPanics(otelhttp.RouteMiddleware(h)),
		"",
		otelhttp.WithRouteTracking(),
		// Cloud Run already records request count and latency for free.
		otelhttp.WithMeterProvider(noop.NewMeterProvider()),
	)
	ready := readiness(draining, checks)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case readinessPath:
			probe(w, r, ready)
		case livenessPath:
			probe(w, r, func(context.Context) bool { return true })
		default:
			traced.ServeHTTP(w, r)
		}
	})
}

// probe answers a health probe with a bare status, so the reason for a
// failure, which the log has, isn't exposed to the internet.
func probe(w http.ResponseWriter, r *http.Request, healthy func(context.Context) bool) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	if healthy(r.Context()) {
		w.WriteHeader(http.StatusOK)
	} else {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
}

// readiness runs every check in parallel under one deadline, and fails
// while draining.
func readiness(draining *atomic.Bool, checks []readinessCheck) func(context.Context) bool {
	return func(ctx context.Context) bool {
		if draining.Load() {
			return false
		}
		if len(checks) == 0 {
			return true
		}
		ctx, cancel := context.WithTimeout(ctx, readinessTimeout)
		defer cancel()

		results := make(chan error, len(checks))
		for _, c := range checks {
			go func() { results <- runCheck(ctx, c) }()
		}
		healthy := true
		for remaining := len(checks); remaining > 0; remaining-- {
			select {
			case err := <-results:
				if err != nil {
					healthy = false
					slog.WarnContext(ctx, "readiness check failed", "error", err)
				}
			case <-ctx.Done():
				slog.WarnContext(ctx, "readiness checks timed out", "timeout", readinessTimeout, "unfinished", remaining)
				return false
			}
		}
		return healthy
	}
}

// runCheck runs one readiness check, turning a panic into an error, since
// nothing else would recover it in this goroutine.
func runCheck(ctx context.Context, c readinessCheck) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("%s: panic: %v", c.name, v)
			stack := fmt.Sprintf("panic: %v\n\n%s", v, debug.Stack())
			slog.ErrorContext(ctx, "panic in readiness check", "check", c.name, "panic", v, slogcloud.StackTrace(stack))
		}
	}()
	if err := c.check(ctx); err != nil {
		return fmt.Errorf("%s: %w", c.name, err)
	}
	return nil
}

// recoverPanics logs a panic in h with its stack and answers 500, or aborts
// the connection if the response has started. It also adds the request to
// the context for Error Reporting.
func recoverPanics(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, original *http.Request) {
		r := original.WithContext(slogcloud.ContextWithRequest(original.Context(), original))
		defer func() {
			// net/http removes the temporary files of a parsed multipart
			// form only from the request it passed in, not from this copy.
			if r.MultipartForm != nil {
				original.MultipartForm = r.MultipartForm
			}
		}()
		tracked := &trackingWriter{ResponseWriter: w}
		defer func() {
			v := recover()
			if v == nil {
				return
			}
			if v == http.ErrAbortHandler {
				panic(v)
			}
			stack := fmt.Sprintf("panic: %v\n\n%s", v, debug.Stack())
			slog.ErrorContext(r.Context(), "panic serving request", "panic", v, slogcloud.StackTrace(stack))
			if tracked.started() {
				panic(http.ErrAbortHandler)
			}
			http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		}()
		h.ServeHTTP(tracked, r)
	})
}

// trackingWriter records whether the response has started.
type trackingWriter struct {
	http.ResponseWriter
	mu      sync.Mutex
	written bool
}

func (w *trackingWriter) WriteHeader(code int) {
	if code >= 200 || code == http.StatusSwitchingProtocols {
		w.mark()
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *trackingWriter) Write(b []byte) (int, error) {
	w.mark()
	return w.ResponseWriter.Write(b)
}

// Flush implements http.Flusher, which handlers often check for directly.
func (w *trackingWriter) Flush() {
	w.mark()
	_ = http.NewResponseController(w.ResponseWriter).Flush()
}

// Hijack implements http.Hijacker, which WebSocket libraries check for
// directly.
func (w *trackingWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	w.mark()
	return http.NewResponseController(w.ResponseWriter).Hijack()
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (w *trackingWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *trackingWriter) mark() {
	w.mu.Lock()
	w.written = true
	w.mu.Unlock()
}

func (w *trackingWriter) started() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.written
}
