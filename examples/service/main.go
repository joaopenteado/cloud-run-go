// Command service is a small Cloud Run service built on the run package.
//
// Run it locally with:
//
//	go run ./service
//	curl localhost:8080/greetings/gopher
//
// The examples module builds against this repository's run and slogcloud
// through replace directives, so it can't be deployed with --source from
// this directory: Cloud Build would upload only examples/. In your own module,
// require a released version of run and deploy with:
//
//	gcloud run deploy greeter --source . --set-build-env-vars GOOGLE_BUILDABLE=./service \
//	  --startup-probe httpGet.path=/health/ready,periodSeconds=1,failureThreshold=60 \
//	  --liveness-probe httpGet.path=/health/live
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/penteado-cloud/cloud-run-go/run"
)

func main() {
	run.Main(func(ctx context.Context) error {
		greetings, err := otel.Meter("greeter").Int64Counter("greeter.greetings",
			metric.WithDescription("Greetings sent, by language."))
		if err != nil {
			return err
		}
		s := &server{greetings: greetings}

		mux := http.NewServeMux()
		mux.HandleFunc("GET /greetings/{name}", s.greet)
		return run.Serve(ctx, mux, run.WithReadinessCheck("dictionary", s.ready))
	})
}

type server struct {
	greetings metric.Int64Counter
}

func (s *server) greet(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if name == "panic" {
		panic("asked to panic")
	}
	language := r.URL.Query().Get("language")
	if language == "" {
		language = "en"
	}
	greeting, ok := map[string]string{"en": "Hello", "ja": "こんにちは", "pt": "Olá"}[language]
	if !ok {
		slog.WarnContext(r.Context(), "unknown language", "language", language)
		http.Error(w, "unknown language", http.StatusBadRequest)
		return
	}
	s.greetings.Add(r.Context(), 1, metric.WithAttributes(attribute.String("language", language)))
	slog.InfoContext(r.Context(), "greeting", "name", name, "language", language)
	fmt.Fprintf(w, "%s, %s!\n", greeting, name)
}

// ready would check a database or another dependency the service needs.
func (s *server) ready(context.Context) error { return nil }
