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

func ExampleMain_workerPool() {
	run.Main(func(ctx context.Context) error {
		go func() {
			// Pull work until ctx is cancelled.
		}()
		// Serve only the health checks.
		return run.Serve(ctx, nil)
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
