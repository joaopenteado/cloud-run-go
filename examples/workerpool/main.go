// Command workerpool is a small Cloud Run worker pool built on the run
// package. It processes messages and answers health probes, and on SIGTERM it
// finishes the message in hand before exiting.
//
// Run it locally with:
//
//	go run ./workerpool
package main

import (
	"context"
	"log/slog"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/penteado-cloud/cloud-run-go/run"
)

func main() {
	run.Main(func(ctx context.Context) error {
		// The group waits for both functions, and stops both if one fails.
		// Without it, Main would exit while a message is being processed.
		group, ctx := errgroup.WithContext(ctx)
		group.Go(func() error { return run.Serve(ctx, nil) })
		group.Go(func() error { return work(ctx) })
		return group.Wait()
	})
}

// work processes messages until ctx is cancelled.
func work(ctx context.Context) error {
	for message := 1; ; message++ {
		// Pull the next message here, with ctx, so that a shutdown stops the
		// wait.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
		// Finish a message once it's started, even during a shutdown. Cloud
		// Run allows 10 seconds.
		if err := process(context.WithoutCancel(ctx), message); err != nil {
			return err
		}
	}
}

func process(ctx context.Context, message int) error {
	time.Sleep(2 * time.Second)
	slog.InfoContext(ctx, "processed", "message", message)
	return nil
}
