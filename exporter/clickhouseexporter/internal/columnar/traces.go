// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package columnar // import "github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter/internal/columnar"

import (
	"time"

	"github.com/ClickHouse/ch-go/proto"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter/internal"
)

// TracesFeatures lists the optional columns found in the traces table.
type TracesFeatures struct {
	ScopeAttributes bool
}

// TracesBlock holds the columns of one insert into the traces table. It is
// reused across inserts and must not be copied or shared between goroutines.
type TracesBlock struct {
	timestamp      proto.ColDateTime64
	traceID        proto.ColStr
	spanID         proto.ColStr
	parentSpanID   proto.ColStr
	traceState     proto.ColStr
	spanName       dictStr
	spanKind       dictStr
	serviceName    dictStr
	resourceAttrs  *mapCol
	scopeName      proto.ColStr
	scopeVersion   proto.ColStr
	spanAttrs      *mapCol
	duration       proto.ColUInt64
	statusCode     dictStr
	statusMessage  proto.ColStr
	eventTime      proto.ColDateTime64
	eventName      dictStr
	eventAttrs     *mapCol
	linkTraceID    proto.ColStr
	linkSpanID     proto.ColStr
	linkTraceState proto.ColStr
	linkAttrs      *mapCol
	scopeAttrs     *mapCol // nil without TracesFeatures.ScopeAttributes

	events, links nested
	input         proto.Input
}

// NewTracesBlock returns an empty block for a traces table with the given
// optional columns.
func NewTracesBlock(f TracesFeatures) *TracesBlock {
	b := &TracesBlock{
		resourceAttrs: newMapCol(),
		spanAttrs:     newMapCol(),
		eventAttrs:    newMapCol(),
		linkAttrs:     newMapCol(),
	}
	b.timestamp.WithPrecision(proto.PrecisionNano)
	b.eventTime.WithPrecision(proto.PrecisionNano)
	b.input = proto.Input{
		{Name: "Timestamp", Data: &b.timestamp},
		{Name: "TraceId", Data: &b.traceID},
		{Name: "SpanId", Data: &b.spanID},
		{Name: "ParentSpanId", Data: &b.parentSpanID},
		{Name: "TraceState", Data: &b.traceState},
		{Name: "SpanName", Data: &b.spanName},
		{Name: "SpanKind", Data: &b.spanKind},
		{Name: "ServiceName", Data: &b.serviceName},
		{Name: "ResourceAttributes", Data: b.resourceAttrs},
		{Name: "ScopeName", Data: &b.scopeName},
		{Name: "ScopeVersion", Data: &b.scopeVersion},
		{Name: "SpanAttributes", Data: b.spanAttrs},
		{Name: "Duration", Data: &b.duration},
		{Name: "StatusCode", Data: &b.statusCode},
		{Name: "StatusMessage", Data: &b.statusMessage},
		{Name: "Events.Timestamp", Data: nestedArray[time.Time](&b.events, &b.eventTime)},
		{Name: "Events.Name", Data: nestedArray[string](&b.events, &b.eventName)},
		{Name: "Events.Attributes", Data: nestedArray[map[string]string](&b.events, b.eventAttrs)},
		{Name: "Links.TraceId", Data: nestedArray[string](&b.links, &b.linkTraceID)},
		{Name: "Links.SpanId", Data: nestedArray[string](&b.links, &b.linkSpanID)},
		{Name: "Links.TraceState", Data: nestedArray[string](&b.links, &b.linkTraceState)},
		{Name: "Links.Attributes", Data: nestedArray[map[string]string](&b.links, b.linkAttrs)},
	}
	if f.ScopeAttributes {
		b.scopeAttrs = newMapCol()
		b.input = append(b.input, proto.InputColumn{Name: "ScopeAttributes", Data: b.scopeAttrs})
	}
	return b
}

// Append adds one row per span in td.
//
// The block references strings owned by td until Reset, so td must not be
// modified or released before then.
func (b *TracesBlock) Append(td ptrace.Traces) {
	// Index loops: pdata's All iterators allocate on every call here.
	rss := td.ResourceSpans()
	for i := range rss.Len() {
		rs := rss.At(i)
		resAttrs := rs.Resource().Attributes()
		service := b.serviceName.intern(internal.GetServiceName(resAttrs))
		b.resourceAttrs.setGroup(resAttrs)

		sss := rs.ScopeSpans()
		for j := range sss.Len() {
			ss := sss.At(j)
			scope := ss.Scope()
			scopeName, scopeVersion := scope.Name(), scope.Version()
			if b.scopeAttrs != nil {
				b.scopeAttrs.setGroup(scope.Attributes())
			}

			spans := ss.Spans()
			for k := range spans.Len() {
				s := spans.At(k)
				start := s.StartTimestamp()
				b.timestamp.AppendRaw(proto.DateTime64(start))
				traceID, spanID, parentID := s.TraceID(), s.SpanID(), s.ParentSpanID()
				appendID(&b.traceID, traceID[:], traceID.IsEmpty())
				appendID(&b.spanID, spanID[:], spanID.IsEmpty())
				appendID(&b.parentSpanID, parentID[:], parentID.IsEmpty())
				b.traceState.Append(s.TraceState().AsRaw())
				b.spanName.Append(s.Name())
				b.spanKind.Append(s.Kind().String())
				b.serviceName.appendIdx(service)
				b.resourceAttrs.appendGroup()
				b.scopeName.Append(scopeName)
				b.scopeVersion.Append(scopeVersion)
				b.spanAttrs.appendMap(s.Attributes())
				b.duration.Append(uint64(s.EndTimestamp() - start))
				status := s.Status()
				b.statusCode.Append(status.Code().String())
				b.statusMessage.Append(status.Message())

				events := s.Events()
				for e := range events.Len() {
					event := events.At(e)
					b.eventTime.AppendRaw(proto.DateTime64(event.Timestamp()))
					b.eventName.Append(event.Name())
					b.eventAttrs.appendMap(event.Attributes())
				}
				b.events.endRow(b.eventTime.Rows())

				links := s.Links()
				for l := range links.Len() {
					link := links.At(l)
					traceID, spanID := link.TraceID(), link.SpanID()
					appendID(&b.linkTraceID, traceID[:], traceID.IsEmpty())
					appendID(&b.linkSpanID, spanID[:], spanID.IsEmpty())
					b.linkTraceState.Append(link.TraceState().AsRaw())
					b.linkAttrs.appendMap(link.Attributes())
				}
				b.links.endRow(b.linkTraceID.Rows())

				if b.scopeAttrs != nil {
					b.scopeAttrs.appendGroup()
				}
			}
		}
	}
}

// Input returns the columns to insert. Their names, in order, are the INSERT
// column list.
func (b *TracesBlock) Input() proto.Input { return b.input }

// Rows returns the number of rows appended since the last Reset.
func (b *TracesBlock) Rows() int { return b.timestamp.Rows() }

// Reset empties the block and drops its references to pdata, keeping the
// allocated buffers.
func (b *TracesBlock) Reset() { b.input.Reset() }

// nested holds the offsets of the Array columns that a Nested column is
// flattened into. The server rejects blocks whose Nested arrays differ in size,
// so they are only ever appended together.
type nested []*proto.ColUInt64

func nestedArray[T any](n *nested, c proto.ColumnOf[T]) *proto.ColArr[T] {
	a := proto.NewArray(c)
	*n = append(*n, &a.Offsets)
	return a
}

// endRow ends the current row's arrays after element count end.
func (n nested) endRow(end int) {
	for _, o := range n {
		o.Append(uint64(end))
	}
}
