package slogcloud_test

import (
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"runtime/debug"

	"github.com/penteado-cloud/cloud-run-go/slogcloud"
)

func Example() {
	logger := slog.New(slogcloud.NewHandler(os.Stdout, &slogcloud.Options{
		Project: "my-project",
		Service: "api",
		Version: "api-00042-xyz",
	}))
	slog.SetDefault(logger)

	slog.Info("listening", "port", 8080)
}

func ExampleStackTrace() {
	handler := func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				stack := fmt.Sprintf("panic: %v\n\n%s", v, debug.Stack())
				slog.ErrorContext(r.Context(), "panic", "panic", v, slogcloud.StackTrace(stack))
				http.Error(w, "internal error", http.StatusInternalServerError)
			}
		}()
		// ...
	}
	_ = handler
}

func ExampleContextWithRequest() {
	handler := func(w http.ResponseWriter, r *http.Request) {
		ctx := slogcloud.ContextWithRequest(r.Context(), r)
		// Error Reporting shows this request beside the error.
		slog.ErrorContext(ctx, "saving order failed")
	}
	_ = handler
}
