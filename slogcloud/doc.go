// Package slogcloud provides a [log/slog] handler that writes the structured
// JSON format read by Cloud Logging's agents on Cloud Run, GKE and other
// Google Cloud runtimes.
//
// Each record becomes one line of JSON on the handler's writer, with:
//
//   - severity, message and time in the fields Cloud Logging reads;
//   - logging.googleapis.com/sourceLocation from the record's source;
//   - logging.googleapis.com/trace, spanId and trace_sampled from the
//     OpenTelemetry span in the context, so the entry nests under its request
//     in the Logs Explorer;
//   - on ERROR and above, the fields of an Error Reporting ReportedErrorEvent:
//     @type, serviceContext, context.reportLocation, context.httpRequest
//     (see [ContextWithRequest]) and stack_trace (see [StackTrace]).
//
// The first error among a record's attributes is also appended to its
// message, as "message: error", so the error shows in the log list without
// opening the entry. Groups and attributes nest under the top-level fields.
// A top-level attribute named like one of those fields, such as message or
// context, moves into a group named attributes, so that it can't replace the
// field.
//
// The handler depends only on log/slog and the OpenTelemetry trace API, so it
// works in any program, not only one started by the run package.
package slogcloud
