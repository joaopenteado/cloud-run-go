// Package run starts Go programs on Cloud Run: services, jobs and worker
// pools, with logging, tracing, custom metrics, health checks and graceful
// shutdown set up the way Cloud Run expects.
//
// A program's main is one line. A service ends its function with [Serve]:
//
//	func main() {
//		run.Main(func(ctx context.Context) error {
//			mux := http.NewServeMux()
//			mux.HandleFunc("GET /hello", hello)
//			return run.Serve(ctx, mux)
//		})
//	}
//
// A job does its work and returns:
//
//	func main() {
//		run.Main(func(ctx context.Context) error {
//			return process(ctx, run.Task().Index)
//		})
//	}
//
// # What Main sets up
//
// [Main] installs a [log/slog] default logger: Cloud Logging JSON on stdout
// on Cloud Run (see the slogcloud module), text on stderr elsewhere, at the
// level in LOG_LEVEL. On Cloud Run it also exports traces and custom metrics
// over OTLP to telemetry.googleapis.com with Application Default
// Credentials, configured by the standard OTEL_* environment variables.
// Metrics are on so that otel.Meter works in app code, but the library
// records none of its own, because Cloud Run already provides request
// metrics for free.
//
// A worker pool pulls work until its context is cancelled. If it also needs
// HTTP probes, it runs Serve with a nil handler beside the worker, and waits
// for both.
//
// The context passed to the function is cancelled on SIGTERM. Cloud Run
// sends SIGKILL 10 seconds later, so [Serve] drains requests for up to 8
// seconds and Main flushes telemetry in what's left. A second SIGTERM or
// interrupt exits at once.
//
// # Exporting from idle instances
//
// With request-based billing, Cloud Run gives an instance CPU only during
// requests, probes and shutdown, so the OpenTelemetry SDK's export timers
// stall while it's idle. Serve therefore also exports during health probes,
// when no request is active, so a service that scales to zero should have a
// liveness probe. TELEMETRY_FLUSH changes that:
//
//   - probe, the default, exports during health probes.
//   - idle also exports before the last active request ends. That response
//     waits for the export, for up to 2 seconds.
//   - batch leaves exports to the SDK's timers and Main's flush at shutdown.
//
// Metrics are never exported this way within 5 seconds of the last export,
// because Cloud Monitoring would reject them. They wait for a later probe.
//
// # Instance information
//
// Functions that read Cloud Run's environment variables, such as [Service],
// [Job] and [Task], are free to call. [Project] and [Region] ask the
// metadata server the first time they're called and keep the answer.
//
// # Configuration
//
// Every setting is taken from an option in code first, then an environment
// variable, then a default. Deployment choices live in environment
// variables: PORT, LOG_LEVEL, TELEMETRY_FLUSH, OTEL_SDK_DISABLED,
// OTEL_TRACES_SAMPLER, OTEL_EXPORTER_OTLP_ENDPOINT, OTEL_RESOURCE_ATTRIBUTES
// and the rest of the OpenTelemetry SDK's variables. GOOGLE_CLOUD_PROJECT and
// GOOGLE_CLOUD_REGION override the metadata server, which helps locally and
// in tests.
package run
