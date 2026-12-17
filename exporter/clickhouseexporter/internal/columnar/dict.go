// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package columnar // import "github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter/internal/columnar"

import (
	"errors"
	"math"

	"github.com/ClickHouse/ch-go/proto"
)

// dictStr is a LowCardinality(String) column that builds its dictionary while
// rows are appended. proto.ColLowCardinality[string] keeps every row as a
// string and hashes all of them again in Prepare; dictStr keeps one dictionary
// position per row instead, so rows hold no pointers and a value repeated for
// a whole resource or scope is interned once.
//
// The index keys are the appended strings themselves, which usually point
// into pdata. Reset drops them.
type dictStr struct {
	dict  proto.ColStr
	index map[string]uint32
	peak  int                        // largest len(index): clear keeps the map's memory
	raw   proto.ColLowCardinalityRaw // rows live in raw.Keys32 until Prepare
}

var (
	_ proto.ColumnOf[string] = (*dictStr)(nil)
	_ proto.Preparable       = (*dictStr)(nil)
	_ proto.StateEncoder     = (*dictStr)(nil)
)

// intern returns the dictionary position of s, adding s if it is new.
func (d *dictStr) intern(s string) uint32 {
	if i, ok := d.index[s]; ok {
		return i
	}
	if d.index == nil {
		d.index = make(map[string]uint32)
		d.raw.Index = &d.dict
	}
	i := uint32(d.dict.Rows())
	d.dict.Append(s)
	d.index[s] = i
	return i
}

func (d *dictStr) appendIdx(i uint32) { d.raw.Keys32 = append(d.raw.Keys32, i) }

func (d *dictStr) Append(s string) { d.appendIdx(d.intern(s)) }

func (d *dictStr) AppendArr(v []string) {
	for _, s := range v {
		d.Append(s)
	}
}

func (d *dictStr) Row(i int) string { return d.dict.Row(int(d.raw.Keys32[i])) }

func (d *dictStr) Rows() int { return len(d.raw.Keys32) }

func (*dictStr) Type() proto.ColumnType {
	return proto.ColumnTypeLowCardinality.Sub(proto.ColumnTypeString)
}

func (d *dictStr) Reset() {
	d.peak = max(d.peak, len(d.index))
	clear(d.index)
	d.dict.Reset()
	d.raw.Keys8 = d.raw.Keys8[:0]
	d.raw.Keys16 = d.raw.Keys16[:0]
	d.raw.Keys32 = d.raw.Keys32[:0]
}

// Prepare picks the narrowest key type for the dictionary size. It derives the
// keys from raw.Keys32 every time, so the same block can be encoded again.
func (d *dictStr) Prepare() error {
	switch n := d.dict.Rows(); {
	case n <= math.MaxUint8+1:
		d.raw.Key = proto.KeyUInt8
		d.raw.Keys8 = narrow(d.raw.Keys8[:0], d.raw.Keys32)
	case n <= math.MaxUint16+1:
		d.raw.Key = proto.KeyUInt16
		d.raw.Keys16 = narrow(d.raw.Keys16[:0], d.raw.Keys32)
	default:
		d.raw.Key = proto.KeyUInt32
	}
	return nil
}

func narrow[S ~[]E, E uint8 | uint16](dst S, keys []uint32) S {
	for _, k := range keys {
		dst = append(dst, E(k))
	}
	return dst
}

func (d *dictStr) EncodeState(b *proto.Buffer) { d.raw.EncodeState(b) }

func (d *dictStr) EncodeColumn(b *proto.Buffer) { d.raw.EncodeColumn(b) }

func (d *dictStr) WriteColumn(w *proto.Writer) { d.raw.WriteColumn(w) }

func (*dictStr) DecodeColumn(*proto.Reader, int) error {
	return errors.New("columnar: LowCardinality column is insert-only")
}
