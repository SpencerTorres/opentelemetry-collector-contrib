// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package columnar

import (
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/plog"
)

// A steady workload, and batches that take turns at filling different
// columns, create one block per push that runs at the same time, and then no
// more.
func TestPoolReusesBlocks(t *testing.T) {
	batch := func(set func(i int, r plog.LogRecord)) plog.Logs {
		ld := plog.NewLogs()
		records := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
		for i := range 2000 {
			set(i, records.AppendEmpty())
		}
		return ld
	}
	typical := batch(func(i int, r plog.LogRecord) {
		r.Body().SetStr("GET /api/v1/items/" + strconv.Itoa(i))
		for k := range 10 {
			r.Attributes().PutStr("attribute."+strconv.Itoa(k), "value-"+strconv.Itoa(i%50))
		}
	})
	bodies := batch(func(_ int, r plog.LogRecord) { r.Body().SetStr(strings.Repeat("b", 2000)) })
	wide := batch(func(_ int, r plog.LogRecord) {
		for k := range 60 {
			r.Attributes().PutStr("k"+strconv.Itoa(k), strings.Repeat("v", 30))
		}
	})

	for name, batches := range map[string][]plog.Logs{
		"steady": {typical},
		"mixed":  {bodies, wide, typical},
	} {
		for _, pushes := range []int{1, 3} { // at once
			var created atomic.Int64
			pool := NewPool(pushes, func() *LogsBlock {
				created.Add(1)
				return NewLogsBlock(LogsFeatures{})
			})
			for wave := range 2 {
				for round := range 10 {
					var got, done sync.WaitGroup
					got.Add(pushes)
					for g := range pushes {
						done.Go(func() {
							b := pool.Get()
							got.Done()
							got.Wait() // all pushes of the round hold a block
							b.Append(batches[(g+round)%len(batches)])
							pool.Put(b)
						})
					}
					done.Wait()
				}
				require.EqualValues(t, pushes, created.Load(), "%s, %d at once, wave %d", name, pushes, wave)
			}
		}
	}
}
