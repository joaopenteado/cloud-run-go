package slogcloud

import (
	"context"
	"log/slog"
	"net/http"
)

// stackTrace marks an attribute value as a stack trace for Error Reporting.
type stackTrace string

// LogValue makes the stack trace read as a plain string in other handlers.
func (s stackTrace) LogValue() slog.Value { return slog.StringValue(string(s)) }

// StackTrace returns an attribute holding a Go stack trace for Error Reporting.
//
// [Handler] writes it as the top-level stack_trace field,
// wherever the attribute was added, and Error Reporting uses it to group the
// error. Error Reporting recognises Go stacks only in the format of
// [runtime/debug.Stack], optionally preceded by a line such as
// "panic: message" and a blank line, as a crashing program prints. Other
// handlers see an attribute named stack_trace with the trace as a string.
//
// A typical use is in a deferred recover:
//
//	if v := recover(); v != nil {
//		slog.Error("panic", "panic", v, slogcloud.StackTrace(fmt.Sprintf("panic: %v\n\n%s", v, debug.Stack())))
//	}
func StackTrace(trace string) slog.Attr {
	return slog.Any(stackTraceKey, stackTrace(trace))
}

// stackValue reports whether v was made by StackTrace. It looks at the
// unresolved value, since resolving turns it into a string.
func stackValue(v slog.Value) (string, bool) {
	if v.Kind() != slog.KindLogValuer {
		return "", false
	}
	s, ok := v.LogValuer().(stackTrace)
	return string(s), ok
}

// findStack returns the stack trace in a, if a was made by StackTrace.
func findStack(a slog.Attr) (string, bool) { return stackValue(a.Value) }

type requestKey struct{}

type requestInfo struct {
	method, url, userAgent, referrer string
}

// ContextWithRequest returns a context that carries r's method, URL, user
// agent and referrer. ERROR records logged with that context get them in
// Error Reporting's context.httpRequest field, which shows the request beside
// the error.
//
// The run package's Serve does this for every request; call it yourself only
// when serving HTTP some other way.
func ContextWithRequest(ctx context.Context, r *http.Request) context.Context {
	url := *r.URL
	if url.Host == "" {
		url.Host = r.Host
	}
	if url.Scheme == "" {
		url.Scheme = "http"
		if r.TLS != nil {
			url.Scheme = "https"
		}
		if forwarded := r.Header.Get("X-Forwarded-Proto"); forwarded != "" {
			url.Scheme = forwarded
		}
	}
	// Leave credentials out of the log.
	url.User = nil
	return context.WithValue(ctx, requestKey{}, &requestInfo{
		method:    r.Method,
		url:       url.String(),
		userAgent: r.UserAgent(),
		referrer:  r.Referer(),
	})
}
