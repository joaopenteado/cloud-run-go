package run

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeMetadata serves the metadata paths the package asks for and counts
// requests. Set failing to answer 503.
type fakeMetadata struct {
	requests atomic.Int32
	failing  atomic.Bool
	delay    time.Duration
}

func startFakeMetadata(t *testing.T) *fakeMetadata {
	t.Helper()
	f := new(fakeMetadata)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.requests.Add(1)
		if r.Header.Get("Metadata-Flavor") != "Google" {
			http.Error(w, "missing Metadata-Flavor", http.StatusForbidden)
			return
		}
		time.Sleep(f.delay)
		if f.failing.Load() {
			http.Error(w, "unavailable", http.StatusNotFound)
			return
		}
		values := map[string]string{
			"/computeMetadata/v1/project/project-id": "metadata-project",
			"/computeMetadata/v1/instance/region":    "projects/123456789/regions/asia-northeast1",
			"/computeMetadata/v1/instance/id":        "0087244a80c1c3a4b9",
		}
		value, ok := values[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Metadata-Flavor", "Google")
		w.Write([]byte(value))
	}))
	t.Cleanup(server.Close)
	t.Setenv("GCE_METADATA_HOST", strings.TrimPrefix(server.URL, "http://"))
	return f
}

func TestProjectAndRegionFromEnvironment(t *testing.T) {
	clearEnvironment(t)
	metadata := startFakeMetadata(t)
	t.Setenv(projectVariable, "env-project")
	t.Setenv(regionVariable, "us-central1")
	ctx := context.Background()
	if p, err := Project(ctx); p != "env-project" || err != nil {
		t.Errorf("Project() = %q, %v; want env-project", p, err)
	}
	if r, err := Region(ctx); r != "us-central1" || err != nil {
		t.Errorf("Region() = %q, %v; want us-central1", r, err)
	}
	if n := metadata.requests.Load(); n != 0 {
		t.Errorf("made %d metadata requests, want none", n)
	}
}

func TestMetadataFetchedOnceAndCached(t *testing.T) {
	clearEnvironment(t)
	metadata := startFakeMetadata(t)
	ctx := context.Background()

	for range 3 {
		if p, err := Project(ctx); p != "metadata-project" || err != nil {
			t.Fatalf("Project() = %q, %v; want metadata-project", p, err)
		}
		if r, err := Region(ctx); r != "asia-northeast1" || err != nil {
			t.Fatalf("Region() = %q, %v; want asia-northeast1", r, err)
		}
	}
	if n := metadata.requests.Load(); n != 2 {
		t.Errorf("made %d metadata requests, want 2", n)
	}
	if id, err := instanceID(ctx); id != "0087244a80c1c3a4b9" || err != nil {
		t.Errorf("instanceID() = %q, %v", id, err)
	}
}

func TestMetadataErrorsAreNotCached(t *testing.T) {
	clearEnvironment(t)
	metadata := startFakeMetadata(t)
	metadata.failing.Store(true)
	ctx := context.Background()
	if _, err := Project(ctx); err == nil {
		t.Fatal("Project() succeeded against a failing server")
	}
	metadata.failing.Store(false)
	if p, err := Project(ctx); p != "metadata-project" || err != nil {
		t.Errorf("Project() after recovery = %q, %v; want metadata-project", p, err)
	}
}

func TestMetadataConcurrentCallersShareOneFetch(t *testing.T) {
	clearEnvironment(t)
	metadata := startFakeMetadata(t)
	metadata.delay = 20 * time.Millisecond
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			if p, err := Project(context.Background()); p != "metadata-project" || err != nil {
				t.Errorf("Project() = %q, %v", p, err)
			}
		})
	}
	wg.Wait()
	if n := metadata.requests.Load(); n != 1 {
		t.Errorf("made %d metadata requests, want 1", n)
	}
}

func TestMetadataWaitRespectsContext(t *testing.T) {
	release := make(chan struct{})
	l := newLazy(func(context.Context) (string, error) {
		<-release
		return "value", nil
	})
	go l.get(context.Background()) // holds the lock until released
	defer close(release)
	time.Sleep(10 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if _, err := l.get(ctx); err == nil {
		t.Error("get waited past its context's deadline")
	}
}
