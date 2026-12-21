// Package telemetry sets up OpenTelemetry trace and metric export to
// Google Cloud's Telemetry API, telemetry.googleapis.com.
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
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

	// SpanExporter and MetricReader replace the OTLP exporters. Tests use
	// them.
	SpanExporter sdktrace.SpanExporter
	MetricReader sdkmetric.Reader
}

// Setup installs global tracer and meter providers and returns a function
// that flushes and stops them.
func Setup(ctx context.Context, c Config) (shutdown func(context.Context) error, err error) {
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
	shutdowns := []func(context.Context) error{tracerProvider.Shutdown}

	var meterProvider *sdkmetric.MeterProvider
	if c.Metrics {
		reader := c.MetricReader
		if reader == nil {
			options, err := metricOptions(ctx)
			if err != nil {
				return nil, err
			}
			exporter, err := otlpmetricgrpc.New(ctx, options...)
			if err != nil {
				return nil, fmt.Errorf("creating the metric exporter: %w", err)
			}
			// The interval comes from OTEL_METRIC_EXPORT_INTERVAL, 60 s by
			// default.
			reader = sdkmetric.NewPeriodicReader(exporter, sdkmetric.WithMaxExportBatchSize(maxMetricBatch))
		}
		meterProvider = sdkmetric.NewMeterProvider(
			sdkmetric.WithReader(reader),
			sdkmetric.WithResource(res),
		)
		shutdowns = append(shutdowns, meterProvider.Shutdown)
	}

	otel.SetTracerProvider(tracerProvider)
	if meterProvider != nil {
		otel.SetMeterProvider(meterProvider)
	}

	return func(ctx context.Context) error {
		errs := make(chan error, len(shutdowns))
		for _, shutdown := range shutdowns {
			go func() { errs <- shutdown(ctx) }()
		}
		var all []error
		for range shutdowns {
			all = append(all, <-errs)
		}
		return errors.Join(all...)
	}, nil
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
	add(c.InstanceID, semconv.FaaSInstance)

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
		creds, err := googleCredentials(ctx)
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
		creds, err := googleCredentials(ctx)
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

// googleCredentials is a variable so that tests can avoid looking up real
// credentials.
var googleCredentials = func(ctx context.Context) (credentials.PerRPCCredentials, error) {
	creds, err := oauth.NewApplicationDefault(ctx, "https://www.googleapis.com/auth/cloud-platform")
	if err != nil {
		return nil, fmt.Errorf("finding Application Default Credentials for %s: %w", GoogleEndpoint, err)
	}
	return creds, nil
}
