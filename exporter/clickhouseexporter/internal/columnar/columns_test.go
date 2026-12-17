// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package columnar

import (
	"bytes"
	"math"
	"strconv"
	"testing"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

// inputBlock adapts a bare Input for encode.
type inputBlock proto.Input

func (b inputBlock) Input() proto.Input { return proto.Input(b) }
func (b inputBlock) Rows() int          { return b[0].Data.Rows() }
func (inputBlock) Reset()               {}

func TestDictKeyWidths(t *testing.T) {
	for _, tc := range []struct {
		distinct int
		key      proto.CardinalityKey
	}{
		{1, proto.KeyUInt8},
		{256, proto.KeyUInt8},
		{257, proto.KeyUInt16},
		{65536, proto.KeyUInt16},
		{65537, proto.KeyUInt32},
	} {
		t.Run(strconv.Itoa(tc.distinct), func(t *testing.T) {
			var d dictStr
			var want []string
			for i := range 2 * tc.distinct {
				s := strconv.Itoa(i % tc.distinct)
				d.Append(s)
				want = append(want, s)
			}
			data := encode(t, inputBlock{{Name: "c", Data: &d}})
			require.Equal(t, tc.key, d.raw.Key)

			got := new(proto.ColStr).LowCardinality()
			var blk proto.Block
			require.NoError(t, blk.DecodeRawBlock(proto.NewReader(bytes.NewReader(data)), 0, proto.Results{{Name: "c", Data: got}}))
			require.Equal(t, want, got.Values)
		})
	}
}

func TestAppendValueMatchesAsString(t *testing.T) {
	m := pcommon.NewMap()
	m.PutStr("str", "value 🙂")
	m.PutStr("invalid.utf8", "\xff\xfe\x00")
	m.PutInt("int", math.MinInt64)
	m.PutDouble("double", 1.0/3)
	m.PutDouble("double.big", 1e21)
	m.PutDouble("double.nan", math.NaN())
	m.PutBool("bool", true)
	m.PutEmpty("empty")
	m.PutEmptyBytes("bytes").FromRaw([]byte{0, 1, 250})
	m.PutEmptySlice("slice").AppendEmpty().SetStr("a<b>&c")
	m.PutEmptyMap("map").PutDouble("k", 0.5)
	var c proto.ColStr
	for k, v := range m.All() {
		c.Reset()
		appendValue(&c, v)
		assert.Equal(t, v.AsString(), c.Row(0), "%s (%s)", k, v.Type())
	}
}
