// Command job is a small Cloud Run job built on the run package. Each task
// processes its share of the work, chosen by its task index.
//
// Run it locally as the second of three tasks with:
//
//	CLOUD_RUN_TASK_INDEX=1 CLOUD_RUN_TASK_COUNT=3 go run ./job
package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/penteado-cloud/cloud-run-go/run"
)

func main() {
	run.Main(func(ctx context.Context) error {
		task := run.Task()
		items := []string{"alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf"}
		for i := task.Index; i < len(items); i += task.Count {
			if err := process(ctx, items[i]); err != nil {
				return fmt.Errorf("processing %s: %w", items[i], err)
			}
		}
		slog.InfoContext(ctx, "task done", "task", task.Index, "of", task.Count, "attempt", task.Attempt)
		return nil
	})
}

func process(ctx context.Context, item string) error {
	select {
	case <-ctx.Done():
		// Cloud Run sent SIGTERM; give up and let the task be retried.
		return context.Cause(ctx)
	case <-time.After(100 * time.Millisecond):
	}
	slog.InfoContext(ctx, "processed", "item", item)
	return nil
}
