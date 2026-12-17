// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package columnar

import (
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

func TestPoolKeepsBlocksOfRecentBatchSizes(t *testing.T) {
	const mib = 1 << 20
	type pool = Pool[*LogsBlock]
	keep := func(p *pool, held, used int) bool { return p.keep([]size{{held, used}}) }
	// steady puts n blocks of batches that use 8 and 12 MiB, alternately,
	// and hold a quarter more, which are all kept.
	steady := func(p *pool, n int) {
		for i := range n {
			used := (8 + 4*(i%2)) * mib
			require.True(t, keep(p, used*5/4, used))
		}
	}

	// The block of a one-off batch ten times as large is kept for a while.
	p := &pool{}
	steady(p, 100)
	require.True(t, keep(p, 120*mib, 100*mib))
	steady(p, 16)
	require.False(t, keep(p, 120*mib, 10*mib))

	// So are blocks of the usual size when batches become much smaller.
	p = &pool{}
	steady(p, 100)
	require.True(t, keep(p, 15*mib, mib))
	for range 16 {
		require.True(t, keep(p, mib, mib))
	}
	require.False(t, keep(p, 15*mib, mib))

	require.True(t, keep(p, maxRetainedBytes, maxRetainedBytes))
	require.False(t, keep(p, maxRetainedBytes+1, maxRetainedBytes+1))

	// A block that served batches which took turns at filling one of three
	// columns holds about as much as each column used at most.
	p = &pool{}
	for i := range 100 {
		cols := []size{{10 * mib, 0}, {10 * mib, 0}, {10 * mib, 0}}
		cols[i%3].used = 8 * mib
		if keep := p.keep(cols); i >= 2 {
			require.True(t, keep)
		}
	}
}

// The pool does not keep the memory of a one-off large batch while its block
// serves small batches.
func TestPoolDropsBlockOfOneOffBatch(t *testing.T) {
	pool := NewPool(1, func() *LogsBlock { return NewLogsBlock(LogsFeatures{}) })
	ld := plog.NewLogs()
	body := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body()
	body.SetStr(strings.Repeat("x", 1<<20))
	large := pool.Get()
	large.Append(ld)
	pool.Put(large)

	body.SetStr("x")
	for range 20 {
		b := pool.Get()
		b.Append(ld)
		pool.Put(b)
	}
	for range 10 {
		require.NotSame(t, large, pool.Get())
	}
}

// Get takes the block returned last. Put keeps up to the limit of blocks, also
// when more pushes ran at once.
func TestPoolKeepsLimitLastInFirstOut(t *testing.T) {
	created := 0
	pool := NewPool(2, func() *LogsBlock {
		created++
		return NewLogsBlock(LogsFeatures{})
	})
	blocks := []*LogsBlock{pool.Get(), pool.Get(), pool.Get()}
	for _, b := range blocks {
		pool.Put(b)
	}
	require.Same(t, blocks[1], pool.Get())
	require.Same(t, blocks[0], pool.Get())
	require.Equal(t, 3, created)
	require.Equal(t, make([]pooled[*LogsBlock], 2), pool.free[:2], "the pool keeps no taken block")
	pool.Get()
	require.Equal(t, 4, created)
}

// Close releases the pooled blocks and stops the timer; blocks Put later are
// dropped.
func TestPoolClose(t *testing.T) {
	created := 0
	pool := NewPool(2, func() *LogsBlock {
		created++
		return NewLogsBlock(LogsFeatures{})
	})
	a, b := pool.Get(), pool.Get()
	pool.Put(a)
	pool.Close()
	require.False(t, pool.timer.Stop(), "the timer is stopped")
	pool.Put(b)
	require.Empty(t, pool.free)
	pool.Get()
	require.Equal(t, 3, created)
}

// The pool releases the blocks that stayed in it for its idle timeout, also
// when no more pushes follow.
func TestPoolReleasesIdleBlocks(t *testing.T) {
	newPool := func() *Pool[*LogsBlock] {
		return NewPool(2, func() *LogsBlock { return NewLogsBlock(LogsFeatures{}) })
	}
	// release keeps the blocks returned later.
	p := newPool()
	a, b := p.Get(), p.Get()
	p.Put(a)
	p.Put(b)
	p.mu.Lock()
	p.free[0].since = p.free[0].since.Add(-p.idle)
	p.mu.Unlock()
	p.release()
	require.Same(t, b, p.Get())
	require.NotSame(t, a, p.Get())

	p = newPool()
	p.idle = 50 * time.Millisecond
	released := func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return len(p.free) == 0
	}
	a, b = p.Get(), p.Get()
	p.Put(a)
	time.Sleep(p.idle / 2)
	p.Put(b) // released when the timer runs again
	require.Eventually(t, released, 5*time.Second, time.Millisecond)
	p.Put(a) // restarts the timer
	require.Eventually(t, released, 5*time.Second, time.Millisecond)
}

// size bounds what a reset block keeps, also after a batch with many
// distinct values: a cleared map keeps the memory of its largest size.
func TestInputSizeBoundsRetainedMemory(t *testing.T) {
	large := plog.NewLogs()
	records := large.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
	for i := range 100_000 {
		records.AppendEmpty().SetSeverityText(strconv.Itoa(i))
	}
	small := plog.NewLogs()
	small.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
	heap := func() uint64 {
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return m.HeapAlloc
	}

	before := heap()
	b := NewLogsBlock(LogsFeatures{})
	b.Append(large)
	b.Reset()
	b.Append(small)
	s := inputSize(b.Input())
	b.Reset()
	retained := heap() - before
	runtime.KeepAlive(b)
	runtime.KeepAlive(large)
	require.GreaterOrEqual(t, uint64(s.held), retained)
	require.Less(t, s.used, s.held/1000, "the small batch uses a small part")
}

// size counts what a mapCol keeps for the entries of the last map and for the
// key sequences in its slots.
func TestSizeCountsKeySlots(t *testing.T) {
	c := newMapCol()
	c.appendMap(mapOf(t, strings.Split("abcdefghij", "")...))
	held := inputSize(proto.Input{{Data: c}}).held
	c.entries = nil
	require.GreaterOrEqual(t, held-inputSize(proto.Input{{Data: c}}).held, 32*10)
	held = inputSize(proto.Input{{Data: c}}).held
	c.slots = [keySlots]keySlot{}
	require.GreaterOrEqual(t, held-inputSize(proto.Input{{Data: c}}).held, (16+8+4)*10)
}

func inputSize(in proto.Input) (s size) {
	for _, c := range in {
		s.add(c.Data)
	}
	return s
}

// pdataRefs counts what in c may still point into pdata.
func pdataRefs(c proto.ColInput) int {
	switch c := c.(type) {
	case *dictStr:
		return len(c.index)
	case *mapCol:
		n := len(c.keys.index)
		for _, e := range c.entries[:cap(c.entries)] {
			if e != (kv{}) {
				n++
			}
		}
		for _, s := range c.slots {
			for _, k := range s.keys[:cap(s.keys)] {
				if k != "" {
					n++
				}
			}
		}
		return n
	case *proto.ColArr[string]:
		return pdataRefs(c.Data)
	case *proto.ColArr[map[string]string]:
		return pdataRefs(c.Data)
	}
	return 0
}

func TestResetDropsPdataReferences(t *testing.T) {
	// One row with a value in every column.
	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("service.name", "service")
	sl := rl.ScopeLogs().AppendEmpty()
	sl.Scope().Attributes().PutStr("scope", "v")
	r := sl.LogRecords().AppendEmpty()
	r.SetSeverityText("INFO")
	r.Attributes().PutStr("log", "v")
	logs := NewLogsBlock(LogsFeatures{EventName: true})
	logs.Append(ld)

	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "service")
	ss := rs.ScopeSpans().AppendEmpty()
	ss.Scope().Attributes().PutStr("scope", "v")
	s := ss.Spans().AppendEmpty()
	s.SetName("span")
	s.Attributes().PutStr("span", "v")
	s.Events().AppendEmpty().Attributes().PutStr("event", "v")
	s.Links().AppendEmpty().Attributes().PutStr("link", "v")
	traces := NewTracesBlock(TracesFeatures{ScopeAttributes: true})
	traces.Append(td)

	for _, b := range []Block{logs, traces} {
		refs := 0
		for _, c := range b.Input() {
			require.Positive(t, inputSize(proto.Input{c}).held, "size does not count %s", c.Name)
			refs += pdataRefs(c.Data)
		}
		require.Positive(t, refs)

		b.Reset()
		for _, c := range b.Input() {
			require.Zero(t, pdataRefs(c.Data), c.Name)
		}
	}
}
