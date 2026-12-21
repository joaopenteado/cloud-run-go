package run

import (
	"context"
	"os"
	"strings"

	"cloud.google.com/go/compute/metadata"
)

// Values from the metadata server. Each is fetched on first use and kept
// once a fetch succeeds, since none can change while the process runs.
var (
	projectValue = newLazy(func(ctx context.Context) (string, error) {
		// Not metadata.ProjectIDWithContext, which keeps its own cache that
		// tests can't reset.
		return metadata.GetWithContext(ctx, "project/project-id")
	})
	regionValue = newLazy(func(ctx context.Context) (string, error) {
		// The server answers projects/NUMBER/regions/REGION.
		value, err := metadata.GetWithContext(ctx, "instance/region")
		if err != nil {
			return "", err
		}
		return value[strings.LastIndexByte(value, '/')+1:], nil
	})
	instanceValue = newLazy(func(ctx context.Context) (string, error) {
		return metadata.GetWithContext(ctx, "instance/id")
	})
)

// Project returns the Google Cloud project ID the program runs in.
//
// It returns GOOGLE_CLOUD_PROJECT when that's set. Otherwise it asks the
// metadata server on the first call and keeps the answer, so later calls
// cost nothing. A failed lookup isn't kept, so the next call tries again.
// Outside Google Cloud, set GOOGLE_CLOUD_PROJECT, or the call fails once
// ctx is done.
func Project(ctx context.Context) (string, error) {
	if p := os.Getenv(projectVariable); p != "" {
		return p, nil
	}
	return projectValue.get(ctx)
}

// Region returns the Google Cloud region the program runs in, such as
// asia-northeast1.
//
// It returns GOOGLE_CLOUD_REGION when that's set. Otherwise it asks the
// metadata server on the first call and keeps the answer, like [Project].
func Region(ctx context.Context) (string, error) {
	if r := os.Getenv(regionVariable); r != "" {
		return r, nil
	}
	return regionValue.get(ctx)
}

// instanceID returns the ID of the Cloud Run instance, which tells
// instances apart in metrics.
func instanceID(ctx context.Context) (string, error) {
	return instanceValue.get(ctx)
}

// lazy fetches a string at most once successfully.
type lazy struct {
	fetch func(context.Context) (string, error)
	// lock is a one-slot semaphore rather than a mutex, so that a caller
	// waiting for another caller's fetch can give up when its context ends.
	lock  chan struct{}
	value string
	done  bool
}

func newLazy(fetch func(context.Context) (string, error)) *lazy {
	return &lazy{fetch: fetch, lock: make(chan struct{}, 1)}
}

func (l *lazy) get(ctx context.Context) (string, error) {
	select {
	case l.lock <- struct{}{}:
	case <-ctx.Done():
		return "", context.Cause(ctx)
	}
	defer func() { <-l.lock }()
	if l.done {
		return l.value, nil
	}
	value, err := l.fetch(ctx)
	if err != nil {
		return "", err
	}
	l.value, l.done = value, true
	return value, nil
}

// reset forgets the cached value. Tests use it.
func (l *lazy) reset() {
	l.lock <- struct{}{}
	l.value, l.done = "", false
	<-l.lock
}
