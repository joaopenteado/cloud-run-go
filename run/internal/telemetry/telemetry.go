// Package telemetry sets up OpenTelemetry trace and metric export to
// Google Cloud's Telemetry API, telemetry.googleapis.com.
package telemetry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"golang.org/x/oauth2/google"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/oauth"
)

// GoogleEndpoint is the Telemetry API's OTLP gRPC endpoint.
const GoogleEndpoint = "telemetry.googleapis.com:443"

// The Telemetry API accepts at most 200 metric points per request.
const maxMetricBatch = 200

// Config describes the program for the resource that tags every span and
// metric point.
type Config struct {
	Project        string
	Region         string
	InstanceID     string
	ServiceName    string
	ServiceVersion string
	OnCloudRun     bool

	// Metrics turns on the meter provider.
	Metrics bool

	// SpanExporter and MetricExporter replace the OTLP exporters, and
	// MetricReader the whole metric pipeline. Tests use them.
	SpanExporter   sdktrace.SpanExporter
	MetricExporter sdkmetric.Exporter
	MetricReader   sdkmetric.Reader
}

// Telemetry holds the installed providers.
type Telemetry struct {
	tracerProvider *sdktrace.TracerProvider
	meterProvider  *sdkmetric.MeterProvider // nil when metrics are off
	metricExporter *timedExporter           // nil when metrics are off or read by a test
}

// timedExporter remembers when it last exported something. It skips exports
// with no metrics, which the SDK makes when the program has no instruments,
// so that a flush doesn't wait for one.
type timedExporter struct {
	sdkmetric.Exporter
	exportedAt atomic.Pointer[time.Time]
}

func (e *timedExporter) Export(ctx context.Context, data *metricdata.ResourceMetrics) error {
	if len(data.ScopeMetrics) == 0 {
		return nil
	}
	now := time.Now()
	e.exportedAt.Store(&now)
	return e.Exporter.Export(ctx, data)
}

// MetricsExportedAt returns when metrics were last exported, whether by
// FlushMetrics or the SDK's timer. It's the zero time if they never were.
func (t *Telemetry) MetricsExportedAt() time.Time {
	if t.metricExporter != nil {
		if at := t.metricExporter.exportedAt.Load(); at != nil {
			return *at
		}
	}
	return time.Time{}
}

// FlushSpans exports the spans that have ended. The provider keeps working.
func (t *Telemetry) FlushSpans(ctx context.Context) error {
	return t.tracerProvider.ForceFlush(ctx)
}

// FlushMetrics exports the metrics recorded so far. The provider keeps
// working.
func (t *Telemetry) FlushMetrics(ctx context.Context) error {
	if t.meterProvider == nil {
		return nil
	}
	return t.meterProvider.ForceFlush(ctx)
}

// Shutdown flushes and stops the providers.
func (t *Telemetry) Shutdown(ctx context.Context) error {
	calls := []func(context.Context) error{t.tracerProvider.Shutdown}
	if t.meterProvider != nil {
		calls = append(calls, t.meterProvider.Shutdown)
	}
	return inParallel(ctx, calls)
}

// inParallel makes all calls at once, so that a slow one doesn't use up the
// others' time, and joins their errors.
func inParallel(ctx context.Context, calls []func(context.Context) error) error {
	errs := make(chan error, len(calls))
	for _, call := range calls {
		go func() { errs <- call(ctx) }()
	}
	var all []error
	for range calls {
		all = append(all, <-errs)
	}
	return errors.Join(all...)
}

// Setup installs global tracer and meter providers.
func Setup(ctx context.Context, c Config) (*Telemetry, error) {
	res, err := newResource(ctx, c)
	if err != nil {
		return nil, err
	}

	spanExporter := c.SpanExporter
	if spanExporter == nil {
		options, err := traceOptions(ctx)
		if err != nil {
			return nil, err
		}
		spanExporter, err = otlptracegrpc.New(ctx, options...)
		if err != nil {
			return nil, fmt.Errorf("creating the trace exporter: %w", err)
		}
	}
	// The sampler comes from OTEL_TRACES_SAMPLER, which defaults to
	// parentbased_always_on: requests follow Cloud Run's sampling decision in
	// traceparent, and spans with no parent, such as a job's, are sampled.
	tracerProvider := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(spanExporter),
		sdktrace.WithResource(res),
	)

	var meterProvider *sdkmetric.MeterProvider
	var timed *timedExporter
	if c.Metrics {
		reader := c.MetricReader
		if reader == nil {
			exporter := c.MetricExporter
			if exporter == nil {
				options, err := metricOptions(ctx)
				if err != nil {
					return nil, err
				}
				exporter, err = otlpmetricgrpc.New(ctx, options...)
				if err != nil {
					return nil, fmt.Errorf("creating the metric exporter: %w", err)
				}
			}
			timed = &timedExporter{Exporter: exporter}
			// The interval comes from OTEL_METRIC_EXPORT_INTERVAL, 60 s by
			// default.
			reader = sdkmetric.NewPeriodicReader(timed, sdkmetric.WithMaxExportBatchSize(maxMetricBatch))
		}
		meterProvider = sdkmetric.NewMeterProvider(
			sdkmetric.WithReader(reader),
			sdkmetric.WithResource(res),
		)
	}

	otel.SetTracerProvider(tracerProvider)
	if meterProvider != nil {
		otel.SetMeterProvider(meterProvider)
	}

	return &Telemetry{tracerProvider: tracerProvider, meterProvider: meterProvider, metricExporter: timed}, nil
}

// newResource builds the resource by hand rather than with the GCP
// detector, which would ask the metadata server again. Google's OTLP metric
// ingestion rejects points without a location and an instance, so those are
// always set when known. OTEL_RESOURCE_ATTRIBUTES and OTEL_SERVICE_NAME
// override everything.
func newResource(ctx context.Context, c Config) (*resource.Resource, error) {
	var attributes []attribute.KeyValue
	if c.OnCloudRun {
		attributes = append(attributes,
			semconv.CloudProviderGCP,
			semconv.CloudPlatformGCPCloudRun,
		)
	}
	add := func(value string, kv func(string) attribute.KeyValue) {
		if value != "" {
			attributes = append(attributes, kv(value))
		}
	}
	add(c.Project, semconv.CloudAccountID)
	add(c.Project, attribute.Key("gcp.project_id").String)
	add(c.Region, semconv.CloudRegion)
	add(c.ServiceName, semconv.ServiceName)
	add(c.ServiceVersion, semconv.ServiceVersion)
	add(c.InstanceID, semconv.ServiceInstanceID)

	res, err := resource.New(ctx,
		resource.WithSchemaURL(semconv.SchemaURL),
		resource.WithTelemetrySDK(),
		resource.WithAttributes(attributes...),
		resource.WithFromEnv(),
	)
	if err != nil {
		// resource.New returns partial results with errors from detectors,
		// such as a malformed OTEL_RESOURCE_ATTRIBUTES. Keep going with
		// what it could build, as the SDK does.
		otel.Handle(err)
	}
	return res, nil
}

// Endpoint environment variables, general and per signal.
const (
	endpointVariable        = "OTEL_EXPORTER_OTLP_ENDPOINT"
	traceEndpointVariable   = "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"
	metricsEndpointVariable = "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"
)

func traceOptions(ctx context.Context) ([]otlptracegrpc.Option, error) {
	endpoint, defaulted := effectiveEndpoint(traceEndpointVariable)
	var options []otlptracegrpc.Option
	if defaulted {
		options = append(options,
			otlptracegrpc.WithEndpoint(GoogleEndpoint),
			otlptracegrpc.WithCompressor("gzip"),
		)
	}
	if isGoogle(endpoint) {
		creds, err := googleCredentials(ctx, traceHeadersVariable)
		if err != nil {
			return nil, err
		}
		options = append(options, otlptracegrpc.WithDialOption(grpc.WithPerRPCCredentials(creds)))
	}
	return options, nil
}

func metricOptions(ctx context.Context) ([]otlpmetricgrpc.Option, error) {
	endpoint, defaulted := effectiveEndpoint(metricsEndpointVariable)
	var options []otlpmetricgrpc.Option
	if defaulted {
		options = append(options,
			otlpmetricgrpc.WithEndpoint(GoogleEndpoint),
			otlpmetricgrpc.WithCompressor("gzip"),
		)
	}
	if isGoogle(endpoint) {
		creds, err := googleCredentials(ctx, metricsHeadersVariable)
		if err != nil {
			return nil, err
		}
		options = append(options, otlpmetricgrpc.WithDialOption(grpc.WithPerRPCCredentials(creds)))
	}
	return options, nil
}

// effectiveEndpoint returns the endpoint the exporter will use and whether
// it's the library's default, which applies when neither the signal's nor
// the general endpoint variable is set.
func effectiveEndpoint(signalVariable string) (endpoint string, defaulted bool) {
	if e := os.Getenv(signalVariable); e != "" {
		return e, false
	}
	if e := os.Getenv(endpointVariable); e != "" {
		return e, false
	}
	return GoogleEndpoint, true
}

// isGoogle reports whether endpoint is a Google API host, which needs
// Application Default Credentials. Other endpoints, such as a local
// collector, get none.
func isGoogle(endpoint string) bool {
	host := endpoint
	if u, err := url.Parse(endpoint); err == nil && u.Host != "" {
		host = u.Hostname()
	} else if i := strings.LastIndexByte(host, ':'); i >= 0 {
		host = host[:i]
	}
	return host == "googleapis.com" || strings.HasSuffix(host, ".googleapis.com")
}

// Header environment variables, general and per signal.
const (
	headersVariable        = "OTEL_EXPORTER_OTLP_HEADERS"
	traceHeadersVariable   = "OTEL_EXPORTER_OTLP_TRACES_HEADERS"
	metricsHeadersVariable = "OTEL_EXPORTER_OTLP_METRICS_HEADERS"
)

const (
	cloudPlatformScope   = "https://www.googleapis.com/auth/cloud-platform"
	quotaProjectVariable = "GOOGLE_CLOUD_QUOTA_PROJECT"
	quotaProjectHeader   = "x-goog-user-project"
)

// googleCredentials finds Application Default Credentials for a signal
// whose headers come from signalHeadersVariable. It's a variable so that
// tests can avoid looking up real credentials.
var googleCredentials = func(ctx context.Context, signalHeadersVariable string) (credentials.PerRPCCredentials, error) {
	// Token sources from credential files keep this context for every
	// refresh, and Main's context is cancelled on SIGTERM, before the final
	// flush, which may need a new token.
	creds, err := google.FindDefaultCredentials(context.WithoutCancel(ctx), cloudPlatformScope)
	if err != nil {
		return nil, fmt.Errorf("finding Application Default Credentials for %s: %w", GoogleEndpoint, err)
	}
	var perRPC credentials.PerRPCCredentials = oauth.TokenSource{TokenSource: creds.TokenSource}
	if project := quotaProject(creds.JSON, signalHeadersVariable); project != "" {
		perRPC = quotaProjectCredentials{PerRPCCredentials: perRPC, project: project}
	}
	return perRPC, nil
}

// quotaProject returns the project to bill for Telemetry API requests made
// with user credentials, which Google requires: GOOGLE_CLOUD_QUOTA_PROJECT,
// or the quota_project_id that `gcloud auth application-default
// set-quota-project` writes to the credentials file. Service accounts need
// none. It returns "" when an OTLP headers variable already sets the header,
// because Google rejects requests that carry it twice.
func quotaProject(credentialsJSON []byte, signalHeadersVariable string) string {
	for _, variable := range []string{headersVariable, signalHeadersVariable} {
		if strings.Contains(strings.ToLower(os.Getenv(variable)), quotaProjectHeader) {
			return ""
		}
	}
	if project := os.Getenv(quotaProjectVariable); project != "" {
		return project
	}
	var file struct {
		QuotaProjectID string `json:"quota_project_id"`
	}
	if len(credentialsJSON) > 0 && json.Unmarshal(credentialsJSON, &file) == nil {
		return file.QuotaProjectID
	}
	return ""
}

// quotaProjectCredentials adds the quota project header to every request.
type quotaProjectCredentials struct {
	credentials.PerRPCCredentials
	project string
}

func (c quotaProjectCredentials) GetRequestMetadata(ctx context.Context, uri ...string) (map[string]string, error) {
	metadata, err := c.PerRPCCredentials.GetRequestMetadata(ctx, uri...)
	if err != nil {
		return nil, err
	}
	withProject := make(map[string]string, len(metadata)+1)
	maps.Copy(withProject, metadata)
	withProject[quotaProjectHeader] = c.project
	return withProject, nil
}
