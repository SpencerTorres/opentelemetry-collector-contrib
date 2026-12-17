// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

// Package columnar encodes logs and traces for the exporter's map-based tables
// as ClickHouse Native blocks of ch-go proto columns, written directly from
// pdata with the values the exporter inserts through clickhouse-go's
// batch.Append.
//
// A block references the pdata it was filled from until Reset. An insert takes
// a block from a Pool, appends its batch, sends the block's Input and puts the
// block back, which resets it for reuse or drops it.
package columnar // import "github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter/internal/columnar"

import (
	"encoding/hex"
	"strconv"

	"github.com/ClickHouse/ch-go/proto"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

// appendValue appends v.AsString() to c, without the intermediate string for
// the common scalar types.
func appendValue(c *proto.ColStr, v pcommon.Value) {
	start := len(c.Buf)
	switch v.Type() {
	case pcommon.ValueTypeEmpty:
	case pcommon.ValueTypeStr:
		c.Buf = append(c.Buf, v.Str()...)
	case pcommon.ValueTypeInt:
		c.Buf = strconv.AppendInt(c.Buf, v.Int(), 10)
	case pcommon.ValueTypeBool:
		c.Buf = strconv.AppendBool(c.Buf, v.Bool())
	default:
		c.Buf = append(c.Buf, v.AsString()...)
	}
	c.Pos = append(c.Pos, proto.Position{Start: start, End: len(c.Buf)})
}

// appendID appends id in lowercase hex, or "" if the ID is empty, like
// traceutil.TraceIDToHexOrEmptyString and SpanIDToHexOrEmptyString.
func appendID(c *proto.ColStr, id []byte, empty bool) {
	start := len(c.Buf)
	if !empty {
		c.Buf = hex.AppendEncode(c.Buf, id)
	}
	c.Pos = append(c.Pos, proto.Position{Start: start, End: len(c.Buf)})
}
