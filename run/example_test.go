package run_test

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/penteado-cloud/cloud-run-go/run"
)

func ExampleMain_service() {
	run.Main(func(ctx context.Context) error {
		mux := http.NewServeMux()
		mux.HandleFunc("GET /hello", func(w http.ResponseWriter, r *http.Request) {
			slog.InfoContext(r.Context(), "saying hello")
			fmt.Fprintln(w, "Hello!")
		})
		return run.Serve(ctx, mux)
	})
}

func ExampleMain_job() {
	run.Main(func(ctx context.Context) error {
		task := run.Task()
		slog.InfoContext(ctx, "processing shard", "shard", task.Index, "of", task.Count)
		return nil
	})
}

// A worker pool that doesn't use HTTP probes needs no server. To answer probes
// as well, run Serve with a nil handler beside the worker, as
// examples/workerpool in the repository does.
func ExampleMain_workerPool() {
	run.Main(func(ctx context.Context) error {
		for ctx.Err() == nil {
			// Pull one message and finish it, even if ctx is cancelled
			// meanwhile: Cloud Run allows 10 seconds after SIGTERM.
		}
		return nil
	})
}

func ExampleWithReadinessCheck() {
	var db *sql.DB // opened in main
	run.Main(func(ctx context.Context) error {
		return run.Serve(ctx, http.NotFoundHandler(),
			run.WithReadinessCheck("database", db.PingContext),
		)
	})
}

func ExampleProject() {
	run.Main(func(ctx context.Context) error {
		project, err := run.Project(ctx)
		if err != nil {
			return err
		}
		slog.InfoContext(ctx, "running", "project", project, "service", run.Service())
		return nil
	})
}
