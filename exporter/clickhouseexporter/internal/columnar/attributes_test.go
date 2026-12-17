// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package columnar

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter/internal"
)

// randomMaps makes maps whose keys repeat within a map, as pdata keeps them
// from OTLP although its API cannot add them.
type randomMaps struct {
	r                *rand.Rand
	resKeys, logKeys []string
	recent           [][]string // the last keys made
	fresh            int
}

// keys returns the keys of the map that follows a map with keys prev: often
// the same keys in the same order, as from one source, or those of one of the
// last maps, as from sources that take turns; else the same keys in another
// order, one key changed, or new keys, some of them new to the block.
func (g *randomMaps) keys(prev []string) []string {
	var keys []string
	switch n := g.r.IntN(10); {
	case n < 3:
		return prev
	case n < 5 && len(g.recent) > 0:
		return g.recent[g.r.IntN(len(g.recent))]
	case n < 6:
		keys = append([]string(nil), prev...)
		g.r.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
	case n < 7 && len(prev) > 0:
		keys = append([]string(nil), prev...)
		keys[g.r.IntN(len(keys))] = fmt.Sprintf("%c%d", "kK"[g.r.IntN(2)], g.r.IntN(6))
	default:
		keys = make([]string, g.r.IntN(30))
		if g.r.IntN(10) == 0 {
			keys = make([]string, 100+g.r.IntN(400))
		}
		for i := range keys {
			keys[i] = fmt.Sprintf("%c%d", "kK"[g.r.IntN(2)], g.r.IntN(6))
			if g.r.IntN(4) == 0 {
				g.fresh++
				keys[i] = fmt.Sprintf("fresh-%d", g.fresh)
			}
		}
	}
	g.recent = append(g.recent, keys)
	if len(g.recent) > 6 {
		g.recent = g.recent[1:]
	}
	return keys
}

func (g *randomMaps) attributes(keys []string) []any {
	var kvs []any
	for _, k := range keys {
		v := map[string]any{"stringValue": fmt.Sprint(g.r.IntN(100))}
		if g.r.IntN(2) == 0 {
			v = map[string]any{"intValue": g.r.IntN(100)}
		}
		kvs = append(kvs, map[string]any{"key": k, "value": v})
	}
	return kvs
}

// logs returns logs with random resource and log attributes, which follow
// those of the logs before.
func (g *randomMaps) logs(t *testing.T) plog.Logs {
	var resources []any
	for range 300 {
		g.resKeys = g.keys(g.resKeys)
		var records []any
		for range 1 + g.r.IntN(3) {
			g.logKeys = g.keys(g.logKeys)
			records = append(records, map[string]any{"attributes": g.attributes(g.logKeys)})
		}
		resources = append(resources, map[string]any{
			"resource":  map[string]any{"attributes": g.attributes(g.resKeys)},
			"scopeLogs": []any{map[string]any{"logRecords": records}},
		})
	}
	doc, err := json.Marshal(map[string]any{"resourceLogs": resources})
	require.NoError(t, err)
	ld, err := (&plog.JSONUnmarshaler{}).UnmarshalLogs(doc)
	require.NoError(t, err)
	return ld
}

// rowOf returns the row that the row-by-row insert stores for m.
func rowOf(m pcommon.Map) []proto.KV[string, string] {
	row := []proto.KV[string, string]{}
	for it := internal.AttributesToMap(m).Iterator(); it.Next(); {
		row = append(row, proto.KV[string, string]{Key: it.Key().(string), Value: it.Value().(string)})
	}
	return row
}

// The orders that mapCol reuses, and the dictionary positions of their keys,
// give the rows of the row-by-row insert, whose maps are sorted every time:
// over random maps with duplicate keys, across Resets of the block.
func TestMapColMatchesRowByRow(t *testing.T) {
	g := randomMaps{r: rand.New(rand.NewPCG(1, 2))}
	b := NewLogsBlock(LogsFeatures{})
	for range 5 {
		ld := g.logs(t)
		b.Append(ld)
		row := 0
		for _, rl := range ld.ResourceLogs().All() {
			for _, record := range rl.ScopeLogs().At(0).LogRecords().All() {
				require.Equal(t, rowOf(rl.Resource().Attributes()), b.resourceAttrs.RowKV(row), "row %d", row)
				require.Equal(t, rowOf(record.Attributes()), b.logAttrs.RowKV(row), "row %d", row)
				row++
			}
		}
		require.Equal(t, row, b.Rows())
		require.Greater(t, b.resourceAttrs.keys.dict.Rows(), 256)
		require.Greater(t, b.logAttrs.keys.dict.Rows(), 256)
		b.Reset()
	}
}

// mapOf returns a map with keys, which may repeat, and the values 0, 1, ...
func mapOf(t *testing.T, keys ...string) pcommon.Map {
	var kvs []any
	for i, k := range keys {
		kvs = append(kvs, map[string]any{"key": k, "value": map[string]any{"stringValue": strconv.Itoa(i)}})
	}
	record := map[string]any{"attributes": kvs}
	doc, err := json.Marshal(map[string]any{"resourceLogs": []any{
		map[string]any{"scopeLogs": []any{map[string]any{"logRecords": []any{record}}}},
	}})
	require.NoError(t, err)
	ld, err := (&plog.JSONUnmarshaler{}).UnmarshalLogs(doc)
	require.NoError(t, err)
	return ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Attributes()
}

// mapCol sorts the keys of a map only if they are not those of one of the
// last keySlots distinct maps, in the same order; it forgets the least
// recently used one.
func TestMapColKeySlots(t *testing.T) {
	a, b := []string{"b", "a", "c"}, []string{"y", "x"}
	for name, tc := range map[string]struct {
		maps, slots [][]string // slots after the maps, most recent first
	}{
		"alternating": {[][]string{a, b, a, b, a}, [][]string{a, b, {}, {}}},
		"eviction": {
			[][]string{{"1"}, {"2"}, {"3"}, {"4"}, {"5"}, {"1"}, {"4"}},
			[][]string{{"4"}, {"1"}, {"5"}, {"3"}},
		},
		"prefixes": {
			[][]string{a, {"b", "a"}, {"b", "a", "c", "d"}, {"b", "a", "d"}, a},
			[][]string{a, {"b", "a", "d"}, {"b", "a", "c", "d"}, {"b", "a"}},
		},
		"duplicate keys": {
			[][]string{{"k", "a", "k"}, {"a", "k", "k"}, {"k", "a", "k"}},
			[][]string{{"k", "a", "k"}, {"a", "k", "k"}, {}, {}},
		},
		"empty maps": {[][]string{a, {}, a, {}, b, {}, a}, [][]string{a, {}, b, {}}},
	} {
		c := newMapCol()
		for row, keys := range tc.maps {
			m := mapOf(t, keys...)
			c.appendMap(m)
			require.Equal(t, rowOf(m), c.RowKV(row), "%s, row %d", name, row)
		}
		slots := [][]string{}
		for _, s := range c.slots {
			slots = append(slots, append([]string{}, s.keys...))
		}
		require.Equal(t, tc.slots, slots, name)
	}
}

// After Reset, mapCol sorts and interns the keys of the first map again: also
// if they are those of a map before, or as many keys as the last map had, all
// empty like the keys that Reset clears, or none.
func TestMapColResetForgetsMaps(t *testing.T) {
	for _, keys := range [][][]string{
		{{"b", "a"}, {"b", "a"}},
		{{"b", "a"}, {"y"}, {"b", "a"}},
		{{"a"}, {""}},
		{{"b", "a"}, {}},
	} {
		c := newMapCol()
		for _, k := range keys[:len(keys)-1] {
			c.appendMap(mapOf(t, k...))
		}
		c.Reset()
		first := mapOf(t, keys[len(keys)-1]...)
		c.appendMap(first)
		c.appendMap(mapOf(t, "z", "y", "x")) // takes the positions of stale keys
		require.Equal(t, rowOf(first), c.RowKV(0), "%q", keys)
	}

	// Nor does it keep the keys of maps before, which point into pdata.
	c := newMapCol()
	for _, keys := range []string{"abc", "d", "e", "f", "g"} { // g takes the slot of abc
		c.appendMap(mapOf(t, strings.Split(keys, "")...))
	}
	c.Reset()
	require.Zero(t, pdataRefs(c))
}
