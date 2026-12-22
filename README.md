# cloud-run-go

[![run reference](https://pkg.go.dev/badge/github.com/penteado-cloud/cloud-run-go/run.svg)](https://pkg.go.dev/github.com/penteado-cloud/cloud-run-go/run)
[![slogcloud reference](https://pkg.go.dev/badge/github.com/penteado-cloud/cloud-run-go/slogcloud.svg)](https://pkg.go.dev/github.com/penteado-cloud/cloud-run-go/slogcloud)

Go modules for programs on [Cloud Run](https://cloud.google.com/run): services, jobs and worker pools.

| Module | What it holds |
|---|---|
| [`run`](run) ([docs](https://pkg.go.dev/github.com/penteado-cloud/cloud-run-go/run)) | `run.Main`, one entry point that sets up logging, tracing, custom metrics and graceful shutdown; `run.Serve`, an HTTP server with health checks and request draining; and functions describing the instance, such as `run.Service()`, `run.Task()` and `run.Project(ctx)`. |
| [`slogcloud`](slogcloud) ([docs](https://pkg.go.dev/github.com/penteado-cloud/cloud-run-go/slogcloud)) | A `log/slog` handler that writes Cloud Logging's structured JSON, with trace correlation and Error Reporting fields. It works without `run`. |

## Use

```sh
go get github.com/penteado-cloud/cloud-run-go/run
```

A service's `main` is one line:

```go
func main() {
	run.Main(func(ctx context.Context) error {
		mux := http.NewServeMux()
		mux.HandleFunc("GET /hello", hello)
		return run.Serve(ctx, mux)
	})
}
```

A job does its work and returns:

```go
func main() {
	run.Main(func(ctx context.Context) error {
		return process(ctx, run.Task().Index)
	})
}
```

[`examples`](examples) has a complete service, job and worker pool.

## What you get

- **Logging.** `slog` writes Cloud Logging JSON on Cloud Run, nested under each request's log through the trace ID, and text locally. `LOG_LEVEL` sets the level. Errors carry Error Reporting's fields, including the stack of a panic.
- **Tracing and metrics.** On Cloud Run, traces and your own metrics go over OTLP to `telemetry.googleapis.com` with Application Default Credentials. The service account needs `roles/telemetry.writer`. Requests join the trace Cloud Run starts. The library records no metrics of its own, because Cloud Run's request metrics are free. Standard `OTEL_*` variables configure the rest, and `OTEL_SDK_DISABLED=true` turns telemetry off.
- **Health checks.** `/health/ready` for startup and readiness probes, with your own checks, and `/health/live` for liveness probes.
- **Shutdown.** SIGTERM cancels the context. `Serve` drains requests for up to 8 seconds, and `Main` flushes telemetry within the 10 seconds Cloud Run allows before SIGKILL, even if your function is still running.

- **Flushing on services that scale to zero.** With request-based billing, Cloud Run gives an instance CPU only during requests, probes and shutdown, so OpenTelemetry's export timers stall while it's idle. `Serve` therefore also exports traces and metrics during health probes, which adds no latency to requests. Set `TELEMETRY_FLUSH=idle` to export as well before the last active request ends, at the cost of up to 2 seconds on that response.

Point the probes at the health endpoints when you deploy:

```sh
gcloud run deploy my-service --source . \
  --startup-probe httpGet.path=/health/ready,periodSeconds=1,failureThreshold=60 \
  --liveness-probe httpGet.path=/health/live
```

Set `periodSeconds=1` on the startup probe. The default is 10, so a first probe that arrives before the server listens can delay a cold start by that long.

The liveness probe also sets how late telemetry can be from an idle instance: 10 seconds by default. Without one, it waits for the next request or for shutdown, up to 15 minutes later, and is lost if the instance crashes first. A service that works between requests needs instance-based billing (`--no-cpu-throttling`), which also keeps the export timers running.

In a worker pool, run the worker and `run.Serve(ctx, nil)` in an `errgroup` and wait for both, as in [`examples/workerpool`](examples/workerpool). `Main` exits when your function returns, so work left in a goroutine is lost.

## Configuration

| Variable | Effect |
|---|---|
| `LOG_LEVEL` | `debug`, `info` (default), `warn` or `error`. |
| `PORT` | Port to listen on, on all interfaces. Cloud Run sets it. Without it, `Serve` listens on `localhost:8080` when run locally. |
| `GOOGLE_CLOUD_PROJECT`, `GOOGLE_CLOUD_REGION` | Override the metadata server, for local runs and tests. |
| `GOOGLE_CLOUD_QUOTA_PROJECT` | Project billed for telemetry sent with user credentials, when running locally with `run.WithTelemetry(true)`. Defaults to the quota project of `gcloud auth application-default login`. |
| `TELEMETRY_FLUSH` | When `Serve` exports telemetry, besides OpenTelemetry's timers and shutdown: `probe` (default) during health probes, `idle` also before the last active request ends, or `batch` for neither. |
| `OTEL_SDK_DISABLED` | `true` turns tracing and metrics off. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Send telemetry somewhere other than Google, such as a local collector. |
| `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG` | Sampling. The default, `parentbased_always_on`, follows Cloud Run's decision for requests. |
| `OTEL_RESOURCE_ATTRIBUTES`, `OTEL_SERVICE_NAME` | Override resource attributes. |

Locally, telemetry is off unless you pass `run.WithTelemetry(true)`. Set environment variables with your own tooling, such as the `[env]` section of `mise.toml`.

## Versions

Each module has its own tags, `run/vX.Y.Z` and `slogcloud/vX.Y.Z`. Both stay below v1 until two services use them, so a minor version can break the API. They support the two most recent Go releases.

## Development

Build both modules together with a workspace, which Git ignores:

```sh
go work init ./run ./slogcloud ./examples
go test -race ./run/... ./slogcloud/...
```

To release, push a tag such as `slogcloud/v0.1.0`. The release workflow tests the module, checks that its `go.mod` has no `replace` directives, creates a GitHub release, and tells the Go module proxy about the version. Release `slogcloud` before a `run` version that needs it. `examples` is never released, so it keeps a `replace` directive and always builds against the `run` in this repository.

## Licence

[MIT](LICENSE)
