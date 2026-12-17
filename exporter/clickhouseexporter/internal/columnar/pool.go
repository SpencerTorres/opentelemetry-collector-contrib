// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package columnar // import "github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter/internal/columnar"

import (
	"slices"
	"sync"
	"time"

	"github.com/ClickHouse/ch-go/proto"
)

// Block is the part of *LogsBlock and *TracesBlock that a transport needs.
type Block interface {
	Input() proto.Input
	Rows() int
	Reset()
}

// maxRetainedBytes bounds the memory a pooled block keeps, as estimated by
// size. A block takes about 1 to 3 KB per row with tens of attributes, and
// 14 KB with 240, so blocks of batches of up to 18,000 such rows are kept.
const maxRetainedBytes = 256 << 20

// idleTimeout is how long a block can stay in the pool before it is released.
const idleTimeout = time.Minute

// Pool hands out blocks to concurrent inserts: exporterhelper calls the
// exporter from several queue consumers at once, and a block can only be used
// by one of them at a time.
//
// Get takes the block returned last, or creates one, so that when fewer
// pushes run at once the same blocks stay in use and the others go idle. Put
// keeps a block, unless the pool holds limit blocks already, if it holds at
// most maxRetainedBytes and at most twice the sum over its columns of the
// most bytes that column used in a batch, reduced by 15/16 for each Put since.
// A block that stays in the pool for idleTimeout is released. So the pool
// retains at most limit blocks, each within the bound that applied at its Put
// and at most maxRetainedBytes, and none idleTimeout after the last Put.
type Pool[B Block] struct {
	newBlock func() B
	limit    int
	idle     time.Duration // idleTimeout; tests shorten it

	mu     sync.Mutex
	free   []pooled[B] // in the order they were returned
	timer  *time.Timer // runs release while free is not empty
	cols   []size      // the sizes of the columns of the block being Put
	recent []int       // per column, the most bytes it used, times 15/16 per Put since
}

type pooled[B any] struct {
	block B
	since time.Time
}

// NewPool returns a pool that creates blocks with newBlock and holds up to
// limit of them, the number of pushes that can run at once.
func NewPool[B Block](limit int, newBlock func() B) *Pool[B] {
	return &Pool[B]{newBlock: newBlock, limit: limit, idle: idleTimeout}
}

// Get returns an empty block.
func (p *Pool[B]) Get() B {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := len(p.free) - 1
	if n < 0 {
		return p.newBlock()
	}
	b := p.free[n].block
	p.free[n] = pooled[B]{}
	p.free = p.free[:n]
	return b
}

// Put keeps b for reuse, reset, which drops its references to pdata, if it is
// not much larger than recent batches and the pool has room; otherwise it
// drops b. The caller must not use b afterwards.
func (p *Pool[B]) Put(b B) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cols = p.cols[:0]
	for _, c := range b.Input() {
		var s size
		s.add(c.Data)
		p.cols = append(p.cols, s)
	}
	if !p.keep(p.cols) || len(p.free) >= p.limit {
		return
	}
	b.Reset()
	p.free = append(p.free, pooled[B]{b, time.Now()})
	switch {
	case p.timer == nil:
		p.timer = time.AfterFunc(p.idle, p.release)
	case len(p.free) == 1:
		p.timer.Reset(p.idle)
	}
}

// Close releases the blocks in the pool and stops the timer; Put drops the
// blocks it gets afterwards.
func (p *Pool[B]) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.limit, p.free = 0, nil
	if p.timer != nil {
		p.timer.Stop()
	}
}

// release drops the blocks returned idle ago or earlier, and runs again when
// the next one will be.
func (p *Pool[B]) release() {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	n := 0
	for n < len(p.free) && now.Sub(p.free[n].since) >= p.idle {
		n++
	}
	p.free = slices.Delete(p.free, 0, n)
	if len(p.free) > 0 {
		p.timer.Reset(p.free[0].since.Add(p.idle).Sub(now))
	}
}

// keep reports whether to keep a block with columns of sizes cols.
func (p *Pool[B]) keep(cols []size) bool {
	if len(p.recent) != len(cols) {
		p.recent = make([]int, len(cols))
	}
	held, recent := 0, 0
	for i, c := range cols {
		p.recent[i] = max(c.used, p.recent[i]*15/16)
		held += c.held
		recent += p.recent[i]
	}
	return held <= maxRetainedBytes && held <= 2*recent
}

// size is the memory held by the buffers of columns, and the part of it that
// the rows appended since the last Reset use.
type size struct{ held, used int }

func addSlice[E any](s *size, elemSize int, v []E) {
	s.held += elemSize * cap(v)
	s.used += elemSize * len(v)
}

// add estimates the memory of the buffers of c on 64-bit platforms.
func (s *size) add(c proto.ColInput) {
	switch c := c.(type) {
	case *proto.ColStr:
		addSlice(s, 1, c.Buf)
		addSlice(s, 16, c.Pos)
	case *proto.ColDateTime64:
		addSlice(s, 8, c.Data)
	case *proto.ColUInt64:
		addSlice(s, 8, *c)
	case *proto.ColUInt8:
		addSlice(s, 1, *c)
	case *dictStr:
		// A map[string]uint32 takes at most ~57 bytes per entry of the most
		// it ever held (groups of eight 24-byte slots, at least 7/16 full),
		// and keeps that memory after clear.
		s.add(&c.dict)
		s.held += 64 * max(c.peak, len(c.index))
		s.used += 64 * len(c.index)
		addSlice(s, 1, c.raw.Keys8)
		addSlice(s, 2, c.raw.Keys16)
		addSlice(s, 4, c.raw.Keys32)
	case *mapCol:
		addSlice(s, 8, c.Offsets)
		s.add(&c.keys)
		s.add(&c.vals)
		addSlice(s, 32, c.entries)
		for _, slot := range c.slots {
			addSlice(s, 16, slot.keys)
			addSlice(s, 8, slot.order)
			addSlice(s, 4, slot.keyIdx)
		}
		s.add(&c.groupVals)
	case *proto.ColArr[time.Time]:
		addSlice(s, 8, c.Offsets)
		s.add(c.Data)
	case *proto.ColArr[string]:
		addSlice(s, 8, c.Offsets)
		s.add(c.Data)
	case *proto.ColArr[map[string]string]:
		addSlice(s, 8, c.Offsets)
		s.add(c.Data)
	}
}
