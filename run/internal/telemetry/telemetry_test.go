package telemetry

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc/credentials"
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
	googleCredentials = func(context.Context) (credentials.PerRPCCredentials, error) {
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
	shutdown, err := Setup(context.Background(), Config{ServiceName: "api", Metrics: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	// The metric reader exports even with no metrics, and nothing listens,
	// so shutdown fails; it must still return by the deadline.
	start := time.Now()
	shutdown(ctx)
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("shutdown took %v, past its 100ms deadline", elapsed)
	}
}

func TestResourceEnvironmentOverrides(t *testing.T) {
	restoreProviders(t)
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "service.name=from-env,deployment.environment.name=staging")
	t.Setenv("OTEL_SERVICE_NAME", "")
	exporter := tracetest.NewInMemoryExporter()
	reader := sdkmetric.NewManualReader()
	shutdown, err := Setup(context.Background(), Config{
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
	defer shutdown(context.Background())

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
