// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package columnar // import "github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter/internal/columnar"

import (
	"github.com/ClickHouse/ch-go/proto"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter/internal"
)

// LogsFeatures lists the optional columns found in the logs table.
type LogsFeatures struct {
	EventName bool
}

// LogsBlock holds the columns of one insert into the logs table. It is reused
// across inserts and must not be copied or shared between goroutines.
type LogsBlock struct {
	timestamp         proto.ColDateTime64
	traceID           proto.ColStr
	spanID            proto.ColStr
	traceFlags        proto.ColUInt8
	severityText      dictStr
	severityNumber    proto.ColUInt8
	serviceName       dictStr
	body              proto.ColStr
	resourceSchemaURL dictStr
	resourceAttrs     *mapCol
	scopeSchemaURL    dictStr
	scopeName         proto.ColStr
	scopeVersion      dictStr
	scopeAttrs        *mapCol
	logAttrs          *mapCol
	eventName         *proto.ColStr // nil without LogsFeatures.EventName

	input proto.Input
}

// NewLogsBlock returns an empty block for a logs table with the given
// optional columns.
func NewLogsBlock(f LogsFeatures) *LogsBlock {
	b := &LogsBlock{
		resourceAttrs: newMapCol(),
		scopeAttrs:    newMapCol(),
		logAttrs:      newMapCol(),
	}
	b.timestamp.WithPrecision(proto.PrecisionNano)
	b.input = proto.Input{
		{Name: "Timestamp", Data: &b.timestamp},
		{Name: "TraceId", Data: &b.traceID},
		{Name: "SpanId", Data: &b.spanID},
		{Name: "TraceFlags", Data: &b.traceFlags},
		{Name: "SeverityText", Data: &b.severityText},
		{Name: "SeverityNumber", Data: &b.severityNumber},
		{Name: "ServiceName", Data: &b.serviceName},
		{Name: "Body", Data: &b.body},
		{Name: "ResourceSchemaUrl", Data: &b.resourceSchemaURL},
		{Name: "ResourceAttributes", Data: b.resourceAttrs},
		{Name: "ScopeSchemaUrl", Data: &b.scopeSchemaURL},
		{Name: "ScopeName", Data: &b.scopeName},
		{Name: "ScopeVersion", Data: &b.scopeVersion},
		{Name: "ScopeAttributes", Data: b.scopeAttrs},
		{Name: "LogAttributes", Data: b.logAttrs},
	}
	if f.EventName {
		b.eventName = new(proto.ColStr)
		b.input = append(b.input, proto.InputColumn{Name: "EventName", Data: b.eventName})
	}
	return b
}

// Append adds one row per log record in ld.
//
// The block references strings owned by ld until Reset, so ld must not be
// modified or released before then.
func (b *LogsBlock) Append(ld plog.Logs) {
	// Index loops: pdata's All iterators allocate on every call here.
	rls := ld.ResourceLogs()
	for i := range rls.Len() {
		rl := rls.At(i)
		resAttrs := rl.Resource().Attributes()
		service := b.serviceName.intern(internal.GetServiceName(resAttrs))
		resURL := b.resourceSchemaURL.intern(rl.SchemaUrl())
		b.resourceAttrs.setGroup(resAttrs)

		sls := rl.ScopeLogs()
		for j := range sls.Len() {
			sl := sls.At(j)
			scope := sl.Scope()
			scopeURL := b.scopeSchemaURL.intern(sl.SchemaUrl())
			scopeName := scope.Name()
			scopeVersion := b.scopeVersion.intern(scope.Version())
			b.scopeAttrs.setGroup(scope.Attributes())

			records := sl.LogRecords()
			for k := range records.Len() {
				r := records.At(k)
				ts := r.Timestamp()
				if ts == 0 {
					ts = r.ObservedTimestamp()
				}
				b.timestamp.AppendRaw(proto.DateTime64(ts))
				traceID, spanID := r.TraceID(), r.SpanID()
				appendID(&b.traceID, traceID[:], traceID.IsEmpty())
				appendID(&b.spanID, spanID[:], spanID.IsEmpty())
				b.traceFlags.Append(uint8(r.Flags()))
				b.severityText.Append(r.SeverityText())
				b.severityNumber.Append(uint8(r.SeverityNumber()))
				b.serviceName.appendIdx(service)
				appendValue(&b.body, r.Body())
				b.resourceSchemaURL.appendIdx(resURL)
				b.resourceAttrs.appendGroup()
				b.scopeSchemaURL.appendIdx(scopeURL)
				b.scopeName.Append(scopeName)
				b.scopeVersion.appendIdx(scopeVersion)
				b.scopeAttrs.appendGroup()
				b.logAttrs.appendMap(r.Attributes())
				if b.eventName != nil {
					b.eventName.Append(r.EventName())
				}
			}
		}
	}
}

// Input returns the columns to insert. Their names, in order, are the INSERT
// column list.
func (b *LogsBlock) Input() proto.Input { return b.input }

// Rows returns the number of rows appended since the last Reset.
func (b *LogsBlock) Rows() int { return b.timestamp.Rows() }

// Reset empties the block and drops its references to pdata, keeping the
// allocated buffers.
func (b *LogsBlock) Reset() { b.input.Reset() }
