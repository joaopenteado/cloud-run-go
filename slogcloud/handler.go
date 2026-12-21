package slogcloud

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"reflect"
	"runtime"
	"strconv"
	"sync"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel/trace"
)

// Field names that Cloud Logging and Error Reporting read from a JSON log
// line.
const (
	severityKey       = "severity"
	messageKey        = "message"
	timeKey           = "time"
	sourceLocationKey = "logging.googleapis.com/sourceLocation"
	traceKey          = "logging.googleapis.com/trace"
	spanIDKey         = "logging.googleapis.com/spanId"
	traceSampledKey   = "logging.googleapis.com/trace_sampled"
	typeKey           = "@type"
	serviceContextKey = "serviceContext"
	contextKey        = "context"
	stackTraceKey     = "stack_trace"

	reportedErrorEventType = "type.googleapis.com/google.devtools.clouderrorreporting.v1beta1.ReportedErrorEvent"
)

// Options configures a [Handler]. A nil *Options is the same as a zero
// Options.
type Options struct {
	// Level is the minimum level logged. Nil means [slog.LevelInfo].
	Level slog.Leveler

	// Project is the Google Cloud project ID. It's needed to write the trace
	// field in the form Cloud Logging correlates,
	// projects/PROJECT/traces/TRACE. When empty, no trace field is written.
	Project string

	// Service and Version form Error Reporting's serviceContext, which groups
	// errors by service and marks the version they first appeared in. On
	// Cloud Run they're usually the service or job name and the revision.
	// When Service is empty, serviceContext is left out.
	Service string
	Version string
}

// Handler is a [slog.Handler] that writes Cloud Logging structured JSON, one
// record per line. It's safe for concurrent use.
type Handler struct {
	options Options
	mu      *sync.Mutex
	writer  io.Writer

	// attrs holds attributes added with WithAttrs, each with the groups that
	// were open when it was added. groups holds the currently open groups.
	attrs  []groupedAttr
	groups []string
}

type groupedAttr struct {
	groups []string
	attr   slog.Attr
}

var _ slog.Handler = (*Handler)(nil)

// NewHandler returns a Handler that writes to w.
func NewHandler(w io.Writer, options *Options) *Handler {
	h := &Handler{mu: new(sync.Mutex), writer: w}
	if options != nil {
		h.options = *options
	}
	return h
}

// Enabled reports whether the handler handles records at level.
func (h *Handler) Enabled(_ context.Context, level slog.Level) bool {
	minimum := slog.LevelInfo
	if h.options.Level != nil {
		minimum = h.options.Level.Level()
	}
	return level >= minimum
}

// WithAttrs returns a Handler that adds attrs to every record, inside the
// groups open on h.
func (h *Handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return h
	}
	clone := *h
	clone.attrs = make([]groupedAttr, len(h.attrs), len(h.attrs)+len(attrs))
	copy(clone.attrs, h.attrs)
	for _, a := range attrs {
		clone.attrs = append(clone.attrs, groupedAttr{groups: h.groups, attr: a})
	}
	return &clone
}

// WithGroup returns a Handler that puts later attributes inside group name.
func (h *Handler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	clone := *h
	clone.groups = append(h.groups[:len(h.groups):len(h.groups)], name)
	return &clone
}

// Handle writes r as one line of JSON.
func (h *Handler) Handle(ctx context.Context, r slog.Record) error {
	// Collect the user attributes into a tree first, so that groups with no
	// attributes can be left out, as slog requires.
	root := &node{}
	var firstError error
	var stack string
	visit := func(a slog.Attr) {
		if firstError == nil {
			firstError = findError(a)
		}
		if s, ok := findStack(a); ok && stack == "" {
			stack = s
		}
	}
	for _, ga := range h.attrs {
		root.insert(ga.groups, ga.attr, visit)
	}
	r.Attrs(func(a slog.Attr) bool {
		root.insert(h.groups, a, visit)
		return true
	})

	buf := new(bytes.Buffer)
	buf.WriteByte('{')
	e := encoder{buf: buf}

	e.key(severityKey)
	e.string(severity(r.Level))

	message := r.Message
	if firstError != nil {
		if message == "" {
			message = errorMessage(firstError)
		} else {
			message += ": " + errorMessage(firstError)
		}
	}
	e.key(messageKey)
	e.string(message)

	if !r.Time.IsZero() {
		e.key(timeKey)
		e.string(r.Time.UTC().Format(time.RFC3339Nano))
	}

	source := frame(r.PC)
	if source.Function != "" || source.File != "" {
		e.key(sourceLocationKey)
		buf.WriteByte('{')
		inner := encoder{buf: buf}
		inner.key("file")
		inner.string(source.File)
		inner.key("line")
		inner.string(strconv.Itoa(source.Line))
		inner.key("function")
		inner.string(source.Function)
		buf.WriteByte('}')
	}

	if span := trace.SpanContextFromContext(ctx); span.IsValid() {
		if h.options.Project != "" {
			e.key(traceKey)
			e.string("projects/" + h.options.Project + "/traces/" + span.TraceID().String())
		}
		e.key(spanIDKey)
		e.string(span.SpanID().String())
		e.key(traceSampledKey)
		e.bool(span.IsSampled())
	}

	if stack != "" {
		e.key(stackTraceKey)
		e.string(stack)
	}

	if r.Level >= slog.LevelError {
		h.writeErrorEvent(&e, ctx, source)
	}

	root.moveReserved()
	for _, child := range root.children {
		e.attr(child)
	}
	buf.WriteString("}\n")

	h.mu.Lock()
	defer h.mu.Unlock()
	_, err := h.writer.Write(buf.Bytes())
	return err
}

// writeErrorEvent writes the fields that make Error Reporting capture the
// entry as a ReportedErrorEvent. The message field is shared with the log
// entry.
func (h *Handler) writeErrorEvent(e *encoder, ctx context.Context, source runtime.Frame) {
	e.key(typeKey)
	e.string(reportedErrorEventType)

	if h.options.Service != "" {
		e.key(serviceContextKey)
		e.buf.WriteByte('{')
		inner := encoder{buf: e.buf}
		inner.key("service")
		inner.string(h.options.Service)
		if h.options.Version != "" {
			inner.key("version")
			inner.string(h.options.Version)
		}
		e.buf.WriteByte('}')
	}

	request, hasRequest := ctx.Value(requestKey{}).(*requestInfo)
	hasSource := source.Function != "" || source.File != ""
	if !hasRequest && !hasSource {
		return
	}
	e.key(contextKey)
	e.buf.WriteByte('{')
	inner := encoder{buf: e.buf}
	if hasRequest {
		inner.key("httpRequest")
		e.buf.WriteByte('{')
		fields := encoder{buf: e.buf}
		fields.key("method")
		fields.string(request.method)
		fields.key("url")
		fields.string(request.url)
		if request.userAgent != "" {
			fields.key("userAgent")
			fields.string(request.userAgent)
		}
		if request.referrer != "" {
			fields.key("referrer")
			fields.string(request.referrer)
		}
		e.buf.WriteByte('}')
	}
	if hasSource {
		inner.key("reportLocation")
		e.buf.WriteByte('{')
		fields := encoder{buf: e.buf}
		fields.key("filePath")
		fields.string(source.File)
		fields.key("lineNumber")
		e.buf.WriteString(strconv.Itoa(source.Line))
		fields.key("functionName")
		fields.string(source.Function)
		e.buf.WriteByte('}')
	}
	e.buf.WriteByte('}')
}

// severity maps a slog level to a Cloud Logging severity. Levels between the
// named slog levels round down, with NOTICE between INFO and WARN, and
// CRITICAL, ALERT and EMERGENCY above ERROR in steps of 4.
func severity(level slog.Level) string {
	switch {
	case level < slog.LevelInfo:
		return "DEBUG"
	case level < slog.LevelInfo+2:
		return "INFO"
	case level < slog.LevelWarn:
		return "NOTICE"
	case level < slog.LevelError:
		return "WARNING"
	case level < slog.LevelError+4:
		return "ERROR"
	case level < slog.LevelError+8:
		return "CRITICAL"
	case level < slog.LevelError+12:
		return "ALERT"
	default:
		return "EMERGENCY"
	}
}

func frame(pc uintptr) runtime.Frame {
	if pc == 0 {
		return runtime.Frame{}
	}
	f, _ := runtime.CallersFrames([]uintptr{pc}).Next()
	return f
}

// findError returns the first error value in a, looking inside groups.
func findError(a slog.Attr) error {
	v := a.Value.Resolve()
	switch v.Kind() {
	case slog.KindAny:
		if err, ok := v.Any().(error); ok && !isNilPointer(err) {
			return err
		}
	case slog.KindGroup:
		for _, child := range v.Group() {
			if err := findError(child); err != nil {
				return err
			}
		}
	}
	return nil
}

// node is a group of attributes, kept in order, built per record.
type node struct {
	key      string
	value    slog.Value // when children is nil
	children []*node
	group    bool
}

// insert adds a under the group path, creating groups as needed. It resolves
// LogValuers, inlines groups with empty keys and drops empty attributes, and
// calls visit for every attribute that remains.
func (n *node) insert(path []string, a slog.Attr, visit func(slog.Attr)) {
	if _, ok := stackValue(a.Value); ok {
		// Written once, at the top level, as Error Reporting expects.
		visit(a)
		return
	}
	a.Value = a.Value.Resolve()
	if a.Equal(slog.Attr{}) {
		return
	}
	target := n
	for _, name := range path {
		target = target.child(name)
	}
	target.add(a, visit)
}

func (n *node) add(a slog.Attr, visit func(slog.Attr)) {
	if _, ok := stackValue(a.Value); ok {
		visit(a)
		return
	}
	a.Value = a.Value.Resolve()
	if a.Equal(slog.Attr{}) {
		return
	}
	if a.Value.Kind() == slog.KindGroup {
		attrs := a.Value.Group()
		if len(attrs) == 0 {
			return
		}
		target := n
		if a.Key != "" {
			target = n.child(a.Key)
		}
		for _, child := range attrs {
			target.add(child, visit)
		}
		return
	}
	visit(a)
	n.children = append(n.children, &node{key: a.Key, value: a.Value})
}

// reservedKeys are the top-level fields the handler writes itself.
var reservedKeys = map[string]bool{
	severityKey:       true,
	messageKey:        true,
	timeKey:           true,
	sourceLocationKey: true,
	traceKey:          true,
	spanIDKey:         true,
	traceSampledKey:   true,
	typeKey:           true,
	serviceContextKey: true,
	contextKey:        true,
	stackTraceKey:     true,
}

// attributesKey is the group that holds top-level attributes whose names
// are reserved.
const attributesKey = "attributes"

// moveReserved moves top-level attributes named like a field the handler
// writes into the attributes group, so they can't duplicate, and possibly
// replace, the entry's message, severity or Error Reporting fields.
func (n *node) moveReserved() {
	var moved []*node
	kept := n.children[:0]
	for _, c := range n.children {
		if reservedKeys[c.key] {
			moved = append(moved, c)
		} else {
			kept = append(kept, c)
		}
	}
	n.children = kept
	if len(moved) == 0 {
		return
	}
	group := n.child(attributesKey)
	group.children = append(group.children, moved...)
}

// child returns the last child group named name, adding one if there is
// none.
func (n *node) child(name string) *node {
	for i := len(n.children) - 1; i >= 0; i-- {
		if c := n.children[i]; c.group && c.key == name {
			return c
		}
	}
	c := &node{key: name, group: true}
	n.children = append(n.children, c)
	return c
}

// empty reports whether a group holds no attributes, directly or below.
func (n *node) empty() bool {
	if !n.group {
		return false
	}
	for _, c := range n.children {
		if !c.empty() {
			return false
		}
	}
	return true
}

// encoder writes the members of one JSON object.
type encoder struct {
	buf      *bytes.Buffer
	notFirst bool
}

func (e *encoder) key(k string) {
	if e.notFirst {
		e.buf.WriteByte(',')
	}
	e.notFirst = true
	writeString(e.buf, k)
	e.buf.WriteByte(':')
}

func (e *encoder) string(s string) { writeString(e.buf, s) }

func (e *encoder) bool(b bool) { e.buf.WriteString(strconv.FormatBool(b)) }

func (e *encoder) attr(n *node) {
	if n.empty() {
		return
	}
	e.key(n.key)
	if n.group {
		e.buf.WriteByte('{')
		inner := encoder{buf: e.buf}
		for _, c := range n.children {
			inner.attr(c)
		}
		e.buf.WriteByte('}')
		return
	}
	writeValue(e.buf, n.value)
}

func writeValue(buf *bytes.Buffer, v slog.Value) {
	switch v.Kind() {
	case slog.KindString:
		writeString(buf, v.String())
	case slog.KindInt64:
		buf.WriteString(strconv.FormatInt(v.Int64(), 10))
	case slog.KindUint64:
		buf.WriteString(strconv.FormatUint(v.Uint64(), 10))
	case slog.KindFloat64:
		f := v.Float64()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			// JSON has no NaN or infinity.
			writeString(buf, strconv.FormatFloat(f, 'g', -1, 64))
		} else {
			buf.WriteString(strconv.FormatFloat(f, 'g', -1, 64))
		}
	case slog.KindBool:
		buf.WriteString(strconv.FormatBool(v.Bool()))
	case slog.KindDuration:
		writeString(buf, v.Duration().String())
	case slog.KindTime:
		writeString(buf, v.Time().UTC().Format(time.RFC3339Nano))
	default:
		writeAny(buf, v.Any())
	}
}

func writeAny(buf *bytes.Buffer, v any) {
	switch v := v.(type) {
	case nil:
		buf.WriteString("null")
		return
	case error:
		// Errors rarely marshal to anything useful, and the message is
		// what a reader wants.
		if _, ok := v.(json.Marshaler); !ok {
			writeString(buf, errorMessage(v))
			return
		}
	}
	b, panicked, err := marshal(v)
	switch {
	case panicked:
		writeString(buf, err.Error())
	case err != nil:
		writeString(buf, fmt.Sprintf("%+v", v))
	default:
		buf.Write(b)
	}
}

// marshal is json.Marshal, with a panic in a MarshalJSON method recovered
// and reported, as slog's own handlers do.
func marshal(v any) (b []byte, panicked bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			b, panicked, err = nil, true, fmt.Errorf("!PANIC: %v", r)
		}
	}()
	b, err = json.Marshal(v)
	return b, false, err
}

// errorMessage returns err.Error(), recovering from a panic in it. A nil
// pointer whose Error method dereferences it reads "<nil>", as in slog's
// own handlers.
func errorMessage(err error) (message string) {
	defer func() {
		if r := recover(); r != nil {
			if v := reflect.ValueOf(err); v.Kind() == reflect.Pointer && v.IsNil() {
				message = "<nil>"
				return
			}
			message = fmt.Sprintf("!PANIC: %v", r)
		}
	}()
	return err.Error()
}

// isNilPointer reports whether err is a typed nil pointer, which a log
// reader wouldn't count as an error.
func isNilPointer(err error) bool {
	v := reflect.ValueOf(err)
	return v.Kind() == reflect.Pointer && v.IsNil()
}

// writeString writes s as a JSON string. Unlike encoding/json, it leaves <, >
// and & unescaped, which keeps logged URLs and HTML readable.
func writeString(buf *bytes.Buffer, s string) {
	buf.WriteByte('"')
	start := 0
	for i := 0; i < len(s); {
		b := s[i]
		if b < utf8.RuneSelf {
			if b >= 0x20 && b != '"' && b != '\\' {
				i++
				continue
			}
			buf.WriteString(s[start:i])
			switch b {
			case '"', '\\':
				buf.WriteByte('\\')
				buf.WriteByte(b)
			case '\n':
				buf.WriteString(`\n`)
			case '\r':
				buf.WriteString(`\r`)
			case '\t':
				buf.WriteString(`\t`)
			default:
				const hex = "0123456789abcdef"
				buf.WriteString(`\u00`)
				buf.WriteByte(hex[b>>4])
				buf.WriteByte(hex[b&0xf])
			}
			i++
			start = i
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			buf.WriteString(s[start:i])
			buf.WriteString(`\ufffd`)
			i += size
			start = i
			continue
		}
		// U+2028 and U+2029 are valid JSON but break JavaScript readers.
		if r == '\u2028' || r == '\u2029' {
			buf.WriteString(s[start:i])
			fmt.Fprintf(buf, `\u%04x`, r)
			i += size
			start = i
			continue
		}
		i += size
	}
	buf.WriteString(s[start:])
	buf.WriteByte('"')
}
