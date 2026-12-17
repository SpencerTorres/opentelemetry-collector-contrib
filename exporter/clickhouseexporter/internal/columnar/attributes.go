// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package columnar // import "github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter/internal/columnar"

import (
	"slices"
	"strings"

	"github.com/ClickHouse/ch-go/proto"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

// mapCol is a Map(LowCardinality(String), String) attribute column. The
// embedded ColMap encodes it; keys and vals are its Keys and Values. Its rows
// are appended either with appendMap or with setGroup and appendGroup.
type mapCol struct {
	proto.ColMap[string, string]
	keys dictStr
	vals proto.ColStr

	// entries holds the entries of the last map, in its order. slots holds
	// the key sequences of the last distinct maps, most recent first, so
	// slots[0] is that of the last map. A map with the same keys in the same
	// order as one of them, as maps from one call site have, reuses its order
	// and dictionary positions instead of sorting and interning its keys
	// again. entries and slots reference pdata until Reset.
	entries []kv
	slots   [keySlots]keySlot

	// The values of the current resource or scope map, which is repeated on
	// every row of its group, rendered once.
	groupVals proto.ColStr
}

// keySlots is the number of key sequences a mapCol remembers. In 5,000-row
// batches of the OpenTelemetry Demo, where services alternate two or three
// span shapes (Envoy ingress and egress, Next.js server and internal spans),
// 4 slots serve 94 % of span maps and 99 % of log maps, one slot 46 % and
// 95 %, and 8 slots only 2 points more of span maps.
const keySlots = 4

// keySlot is a key sequence, the order that sorts it, and the dictionary
// positions of its keys in that order.
type keySlot struct {
	keys   []string
	order  []int
	keyIdx []uint32
}

func newMapCol() *mapCol {
	c := &mapCol{}
	c.Keys, c.Values = &c.keys, &c.vals
	return c
}

// appendMap appends m as one row.
func (c *mapCol) appendMap(m pcommon.Map) {
	s := c.sort(m)
	c.keys.raw.Keys32 = append(c.keys.raw.Keys32, s.keyIdx...)
	for _, i := range s.order {
		appendValue(&c.vals, c.entries[i].v)
	}
	c.endRow()
}

// setGroup makes m the map that appendGroup repeats.
func (c *mapCol) setGroup(m pcommon.Map) {
	s := c.sort(m)
	c.groupVals.Reset()
	for _, i := range s.order {
		appendValue(&c.groupVals, c.entries[i].v)
	}
}

// appendGroup appends the map last passed to setGroup as one row.
func (c *mapCol) appendGroup() {
	c.keys.raw.Keys32 = append(c.keys.raw.Keys32, c.slots[0].keyIdx...)
	base := len(c.vals.Buf)
	c.vals.Buf = append(c.vals.Buf, c.groupVals.Buf...)
	for _, p := range c.groupVals.Pos {
		c.vals.Pos = append(c.vals.Pos, proto.Position{Start: base + p.Start, End: base + p.End})
	}
	c.endRow()
}

func (c *mapCol) endRow() { c.Offsets.Append(uint64(c.vals.Rows())) }

func (c *mapCol) Reset() {
	c.ColMap.Reset()
	clear(c.entries[:cap(c.entries)])
	c.entries = c.entries[:0]
	for i := range c.slots {
		s := &c.slots[i]
		clear(s.keys[:cap(s.keys)])
		s.keys, s.order, s.keyIdx = s.keys[:0], s.order[:0], s.keyIdx[:0]
	}
	c.groupVals.Reset()
}

type kv struct {
	k string
	v pcommon.Value
}

// sort sets entries to the entries of m and returns the slot of their key
// sequence, which it moves to slots[0]. On a miss it fills the least recently
// used slot: order with the indexes of entries sorted by key, and keyIdx with
// the dictionary positions of the sorted keys, so that similar rows store
// identical key sequences, which compress better. It sorts like the
// exporter's row-by-row insert, whose orderedmap.CollectN sorts the same keys
// in the same order with slices.SortFunc and cmp.Compare, so equal keys keep
// the same order too. The sort only depends on the keys and their order, so
// a slot also sorts a later map with the same keys in the same order. Reset
// empties the slots, so that positions in the dictionary before Reset are not
// reused; an empty slot serves empty maps.
func (c *mapCol) sort(m pcommon.Map) *keySlot {
	last := c.slots[0].keys
	c.entries = c.entries[:0]
	same := m.Len() == len(last)
	for k, v := range m.All() {
		same = same && k == last[len(c.entries)]
		c.entries = append(c.entries, kv{k, v})
	}
	if same {
		return &c.slots[0]
	}
	i := 1
	for i < keySlots && !slices.EqualFunc(c.slots[i].keys, c.entries, func(k string, e kv) bool { return k == e.k }) {
		i++
	}
	if i == keySlots {
		i--
		s := &c.slots[i]
		s.keys, s.order, s.keyIdx = s.keys[:0], s.order[:0], s.keyIdx[:0]
		for j, e := range c.entries {
			s.keys = append(s.keys, e.k)
			s.order = append(s.order, j)
		}
		slices.SortFunc(s.order, func(a, b int) int { return strings.Compare(c.entries[a].k, c.entries[b].k) })
		for _, j := range s.order {
			s.keyIdx = append(s.keyIdx, c.keys.intern(c.entries[j].k))
		}
	}
	s := c.slots[i]
	copy(c.slots[1:i+1], c.slots[:i])
	c.slots[0] = s
	return &c.slots[0]
}
