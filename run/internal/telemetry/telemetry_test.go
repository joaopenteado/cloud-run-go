package telemetry

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/oauth"
)

func TestIsGoogle(t *testing.T) {
	for endpoint, want := range map[string]bool{
		"telemetry.googleapis.com:443":               true,
		"https://telemetry.googleapis.com":           true,
		"https://telemetry.googleapis.com/v1/traces": true,
		"asia-northeast1-telemetry.googleapis.com":   true,
		"localhost:4317":                             false,
		"http://localhost:4317":                      false,
		"https://collector.example.com":              false,
		"https://googleapis.com.example.com":         false,
	} {
		if got := isGoogle(endpoint); got != want {
			t.Errorf("isGoogle(%q) = %v, want %v", endpoint, got, want)
		}
	}
}

func TestEffectiveEndpoint(t *testing.T) {
	t.Setenv(endpointVariable, "")
	t.Setenv(traceEndpointVariable, "")
	if e, defaulted := effectiveEndpoint(traceEndpointVariable); e != GoogleEndpoint || !defaulted {
		t.Errorf("unset: got %q, %v", e, defaulted)
	}
	t.Setenv(endpointVariable, "http://collector:4317")
	if e, defaulted := effectiveEndpoint(traceEndpointVariable); e != "http://collector:4317" || defaulted {
		t.Errorf("general variable: got %q, %v", e, defaulted)
	}
	t.Setenv(traceEndpointVariable, "http://traces:4317")
	if e, defaulted := effectiveEndpoint(traceEndpointVariable); e != "http://traces:4317" || defaulted {
		t.Errorf("signal variable: got %q, %v", e, defaulted)
	}
}

// stubCredentials replaces Application Default Credentials and counts
// lookups.
func stubCredentials(t *testing.T, err error) *int {
	t.Helper()
	calls := new(int)
	original := googleCredentials
	googleCredentials = func(context.Context, string) (credentials.PerRPCCredentials, error) {
		*calls++
		return nil, err
	}
	t.Cleanup(func() { googleCredentials = original })
	return calls
}

func TestCredentialsOnlyForGoogle(t *testing.T) {
	calls := stubCredentials(t, nil)
	ctx := context.Background()

	t.Setenv(endpointVariable, "")
	t.Setenv(traceEndpointVariable, "")
	t.Setenv(metricsEndpointVariable, "")
	if _, err := traceOptions(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := metricOptions(ctx); err != nil {
		t.Fatal(err)
	}
	if *calls != 2 {
		t.Errorf("default endpoint: looked up credentials %d times, want 2", *calls)
	}

	*calls = 0
	t.Setenv(endpointVariable, "http://localhost:4317")
	if _, err := traceOptions(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := metricOptions(ctx); err != nil {
		t.Fatal(err)
	}
	if *calls != 0 {
		t.Errorf("local collector: looked up credentials %d times, want 0", *calls)
	}
}

func TestSetupFailsWithoutCredentials(t *testing.T) {
	stubCredentials(t, errors.New("no credentials"))
	t.Setenv(endpointVariable, "")
	t.Setenv(traceEndpointVariable, "")
	if _, err := Setup(context.Background(), Config{}); err == nil {
		t.Error("Setup succeeded without credentials for Google's endpoint")
	}
}

func restoreProviders(t *testing.T) {
	tracerProvider, meterProvider := otel.GetTracerProvider(), otel.GetMeterProvider()
	t.Cleanup(func() {
		otel.SetTracerProvider(tracerProvider)
		otel.SetMeterProvider(meterProvider)
	})
}

func TestSetupWithCollector(t *testing.T) {
	restoreProviders(t)
	stubCredentials(t, errors.New("must not be called"))
	// Exporters connect lazily, so nothing needs to listen here.
	t.Setenv(endpointVariable, "http://localhost:4317")
	telemetry, err := Setup(context.Background(), Config{ServiceName: "api", Metrics: true})
	if err != nil {
		t.Fatal(err)
	}
	counter, err := otel.Meter("test").Int64Counter("events")
	if err != nil {
		t.Fatal(err)
	}
	counter.Add(context.Background(), 1)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	// Nothing listens, so shutdown fails; it must still return by the
	// deadline.
	start := time.Now()
	if err := telemetry.Shutdown(ctx); err == nil {
		t.Error("shutdown succeeded with nothing to export to")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("shutdown took %v, past its 100ms deadline", elapsed)
	}
}

// TestEmptyMetricExports checks that a program with no instruments doesn't
// wait for exports of nothing.
func TestEmptyMetricExports(t *testing.T) {
	restoreProviders(t)
	stubCredentials(t, errors.New("must not be called"))
	t.Setenv(endpointVariable, "http://localhost:4317")
	telemetry, err := Setup(context.Background(), Config{ServiceName: "api", Metrics: true})
	if err != nil {
		t.Fatal(err)
	}
	// Nothing listens, so a real export would fail.
	if err := telemetry.FlushMetrics(t.Context()); err != nil {
		t.Errorf("FlushMetrics = %v, want nil", err)
	}
	if at := telemetry.MetricsExportedAt(); !at.IsZero() {
		t.Errorf("MetricsExportedAt = %v, want the zero time", at)
	}
}

func TestResourceEnvironmentOverrides(t *testing.T) {
	restoreProviders(t)
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "service.name=from-env,deployment.environment.name=staging")
	t.Setenv("OTEL_SERVICE_NAME", "")
	exporter := tracetest.NewInMemoryExporter()
	reader := sdkmetric.NewManualReader()
	telemetry, err := Setup(context.Background(), Config{
		Project:      "p",
		Region:       "r",
		InstanceID:   "i",
		ServiceName:  "api",
		OnCloudRun:   true,
		Metrics:      true,
		SpanExporter: exporter, MetricReader: reader,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer telemetry.Shutdown(context.Background())

	_, span := otel.Tracer("test").Start(context.Background(), "span")
	span.End()
	if err := otel.GetTracerProvider().(interface {
		ForceFlush(context.Context) error
	}).ForceFlush(context.Background()); err != nil {
		t.Fatal(err)
	}
	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("got %d spans, want 1", len(spans))
	}
	attributes := map[string]string{}
	for _, kv := range spans[0].Resource.Attributes() {
		attributes[string(kv.Key)] = kv.Value.Emit()
	}
	if attributes["service.name"] != "from-env" || attributes["deployment.environment.name"] != "staging" {
		t.Errorf("OTEL_RESOURCE_ATTRIBUTES didn't override: %v", attributes)
	}
	if attributes["cloud.region"] != "r" || attributes["service.instance.id"] != "i" {
		t.Errorf("built-in attributes missing: %v", attributes)
	}
}

// writeCredentials writes an authorized_user credentials file, as `gcloud
// auth application-default login` does, and points ADC at it.
func writeCredentials(t *testing.T, quotaProject string) {
	t.Helper()
	file := map[string]string{
		"type":          "authorized_user",
		"client_id":     "id.apps.googleusercontent.com",
		"client_secret": "secret",
		"refresh_token": "token",
	}
	if quotaProject != "" {
		file["quota_project_id"] = quotaProject
	}
	b, _ := json.Marshal(file)
	path := filepath.Join(t.TempDir(), "credentials.json")
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", path)
}

func TestQuotaProject(t *testing.T) {
	for _, test := range []struct {
		name                     string
		fileProject, environment string
		headers, signalHeaders   string
		want                     string
	}{
		{name: "none"},
		{name: "from the credentials file", fileProject: "file-project", want: "file-project"},
		{name: "environment wins", fileProject: "file-project", environment: "env-project", want: "env-project"},
		{name: "already in the headers", environment: "env-project", headers: "x-goog-user-project=other", want: ""},
		{name: "already in the signal's headers", fileProject: "file-project", signalHeaders: "X-Goog-User-Project=other", want: ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			writeCredentials(t, test.fileProject)
			t.Setenv(quotaProjectVariable, test.environment)
			t.Setenv(headersVariable, test.headers)
			t.Setenv(traceHeadersVariable, test.signalHeaders)

			creds, err := googleCredentials(context.Background(), traceHeadersVariable)
			if err != nil {
				t.Fatal(err)
			}
			got := ""
			if q, ok := creds.(quotaProjectCredentials); ok {
				got = q.project
			}
			if got != test.want {
				t.Errorf("quota project = %q, want %q", got, test.want)
			}
		})
	}
}

type fixedCredentials map[string]string

func (f fixedCredentials) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return f, nil
}

func (fixedCredentials) RequireTransportSecurity() bool { return true }

func TestQuotaProjectHeader(t *testing.T) {
	inner := fixedCredentials{"authorization": "Bearer x"}
	creds := quotaProjectCredentials{PerRPCCredentials: inner, project: "billing"}
	metadata, err := creds.GetRequestMetadata(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if metadata["authorization"] != "Bearer x" || metadata["x-goog-user-project"] != "billing" {
		t.Errorf("metadata = %v", metadata)
	}
	if len(inner) != 1 {
		t.Error("the wrapped credentials' map was changed")
	}
	if !creds.RequireTransportSecurity() {
		t.Error("transport security requirement lost")
	}
}

// TestCredentialsOutliveContext checks that a token refresh after the
// setup context is cancelled, as on SIGTERM before the final flush, still
// works.
func TestCredentialsOutliveContext(t *testing.T) {
	var refreshes atomic.Int32
	tokenServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		refreshes.Add(1)
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"access_token":"fresh","token_type":"Bearer","expires_in":3600}`)
	}))
	defer tokenServer.Close()

	file := map[string]string{
		"type": "authorized_user", "client_id": "id", "client_secret": "secret",
		"refresh_token": "token", "token_uri": tokenServer.URL,
	}
	b, _ := json.Marshal(file)
	path := filepath.Join(t.TempDir(), "credentials.json")
	os.WriteFile(path, b, 0o600)
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", path)
	t.Setenv(quotaProjectVariable, "")

	ctx, cancel := context.WithCancel(context.Background())
	creds, err := googleCredentials(ctx, traceHeadersVariable)
	if err != nil {
		t.Fatal(err)
	}
	cancel()

	// gRPC calls this through GetRequestMetadata on a secure connection.
	token, err := creds.(oauth.TokenSource).Token()
	if err != nil {
		t.Fatalf("token refresh after cancellation: %v", err)
	}
	if token.AccessToken != "fresh" || refreshes.Load() != 1 {
		t.Errorf("token = %q after %d refreshes", token.AccessToken, refreshes.Load())
	}
}
