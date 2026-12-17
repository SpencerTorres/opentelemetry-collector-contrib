// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package clickhouseexporter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"runtime"
	"slices"
	"sync"
	"testing"
	"text/template"
	"time"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	clickhouseproto "github.com/ClickHouse/clickhouse-go/v2/lib/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/featuregate"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter/internal/columnar"
	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter/internal/metadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter/internal/sqltemplates"
)

func setColumnarInsertGate(tb testing.TB, enabled bool) {
	gate := metadata.ExporterClickhouseColumnarInsertFeatureGate
	prev := gate.IsEnabled()
	require.NoError(tb, featuregate.GlobalRegistry().Set(gate.ID(), enabled))
	tb.Cleanup(func() {
		require.NoError(tb, featuregate.GlobalRegistry().Set(gate.ID(), prev))
	})
}

func TestColumnarInsertGateSelectsExporter(t *testing.T) {
	tests := []struct {
		name       string
		gate, json bool
		wantLogs   anyLogsExporter
		wantTraces anyTracesExporter
	}{
		{name: "default", wantLogs: &logsExporter{}, wantTraces: &tracesExporter{}},
		{name: "gate enabled", gate: true, wantLogs: &logsColumnarExporter{}, wantTraces: &tracesColumnarExporter{}},
		{name: "json", json: true, wantLogs: &logsJSONExporter{}, wantTraces: &tracesJSONExporter{}},
		{name: "json ignores gate", gate: true, json: true, wantLogs: &logsJSONExporter{}, wantTraces: &tracesJSONExporter{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setColumnarInsertGate(t, tt.gate)
			cfg := withDefaultConfig(func(c *Config) { c.JSON = tt.json })
			assert.IsType(t, tt.wantLogs, newAnyLogsExporter(zap.NewNop(), cfg))
			assert.IsType(t, tt.wantTraces, newAnyTracesExporter(zap.NewNop(), cfg))
		})
	}
}

func TestRenderColumnarInsertSQL(t *testing.T) {
	in := columnar.NewTracesBlock(columnar.TracesFeatures{ScopeAttributes: true}).Input()
	sql := renderColumnarInsertSQL("otel", "otel_traces", in[:2])
	assert.Equal(t, "INSERT INTO `otel`.`otel_traces` (`Timestamp`, `TraceId`)", sql)

	sql = renderColumnarInsertSQL("otel", "otel_traces", in)
	assert.Contains(t, sql, "`StatusMessage`, `Events.Timestamp`, `Events.Name`, `Events.Attributes`, `Links.TraceId`")
	assert.Contains(t, sql, "`Links.Attributes`, `ScopeAttributes`)")

	// The table is the one that the CREATE TABLE statements name.
	for _, table := range []string{"a.b", `odd\name`, "odd`tick", `odd"quote`} {
		name := sqltemplates.Ident(`my "db"`) + "." + sqltemplates.Ident(table)
		assert.Equal(t, "INSERT INTO "+name+" (`Timestamp`)", renderColumnarInsertSQL(`my "db"`, table, in[:1]))
		for _, tmpl := range []*template.Template{sqltemplates.LogsCreateTableTmpl, sqltemplates.TracesCreateTableTmpl} {
			var ddl bytes.Buffer
			require.NoError(t, tmpl.Execute(&ddl, sqltemplates.CreateTableData{Database: `my "db"`, TableName: table}))
			assert.Contains(t, ddl.String(), "CREATE TABLE IF NOT EXISTS "+name+" ")
		}
	}
}

// insertInputConn records the InsertInput calls. Its other methods are not used.
type insertInputConn struct {
	driver.Conn
	err error

	mu    sync.Mutex
	calls []insertInputCall
}

type insertInputCall struct {
	query   string
	columns []string
	rows    int
	block   []byte // the input as a Native block
}

func (c *insertInputConn) InsertInput(_ context.Context, query string, in proto.Input) error {
	call := insertInputCall{query: query, rows: in[0].Data.Rows()}
	for _, col := range in {
		call.columns = append(call.columns, col.Name)
	}
	var buf proto.Buffer
	if err := (proto.Block{Columns: len(in), Rows: call.rows}).EncodeRawBlock(&buf, 0, in); err != nil {
		return err
	}
	call.block = buf.Buf

	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, call)
	return c.err
}

func newColumnarLogsExporterForTest(tb testing.TB, conn driver.Conn, eventName bool) *logsColumnarExporter {
	e := newLogsColumnarExporter(zap.NewNop(), withDefaultConfig())
	e.db = conn
	e.schemaFeatures.EventName = eventName
	require.NoError(tb, e.startColumnar())
	return e
}

func newColumnarTracesExporterForTest(tb testing.TB, conn driver.Conn, scopeAttributes bool) *tracesColumnarExporter {
	e := newTracesColumnarExporter(zap.NewNop(), withDefaultConfig())
	e.db = conn
	e.schemaFeatures.ScopeAttributes = scopeAttributes
	require.NoError(tb, e.startColumnar())
	return e
}

func TestColumnarStartNeedsInputInserter(t *testing.T) {
	e := newLogsColumnarExporter(zap.NewNop(), withDefaultConfig())
	e.db = noopConn{}
	assert.EqualError(t, e.startColumnar(), "feature gate exporter.clickhouse.columnarInsert: "+
		"the ClickHouse connection clickhouseexporter.noopConn cannot insert columns")
}

// The pool holds a block for each consumer of the sending queue, or for as
// many pushes as clickhouse-go opens connections without the queue.
func TestColumnarConcurrentPushes(t *testing.T) {
	cfg := withDefaultConfig()
	cfg.QueueSettings.Get().NumConsumers = 3
	assert.Equal(t, 3, concurrentPushes(cfg))
	cfg.QueueSettings = configoptional.None[exporterhelper.QueueBatchConfig]()
	assert.Equal(t, 10, concurrentPushes(cfg))
}

func TestColumnarPushLogs(t *testing.T) {
	core, logs := observer.New(zapcore.DebugLevel)
	conn := &insertInputConn{}
	e := newColumnarLogsExporterForTest(t, conn, true)
	e.logger = zap.New(core)

	require.NoError(t, e.pushLogsData(t.Context(), bareLogs(3)))
	require.Len(t, conn.calls, 1)
	assert.Contains(t, conn.calls[0].query, ".`otel_logs` (`Timestamp`, ")
	assert.Equal(t, 3, conn.calls[0].rows)
	assert.Equal(t, "Timestamp", conn.calls[0].columns[0])
	assert.Equal(t, "EventName", conn.calls[0].columns[len(conn.calls[0].columns)-1])

	inserts := logs.FilterMessage("insert logs").All()
	require.Len(t, inserts, 1)
	assert.Equal(t, zapcore.DebugLevel, inserts[0].Level)
	fields := inserts[0].ContextMap()
	assert.Equal(t, int64(3), fields["records"])
	for _, name := range []string{"process_cost", "network_cost", "total_cost"} {
		assert.Contains(t, fields, name)
	}
}

func TestColumnarPushSkipsEmptyBatch(t *testing.T) {
	conn := &insertInputConn{}
	e := newColumnarLogsExporterForTest(t, conn, true)

	require.NoError(t, e.pushLogsData(t.Context(), plog.NewLogs()))
	ld := plog.NewLogs()
	ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
	require.NoError(t, e.pushLogsData(t.Context(), ld))
	assert.Empty(t, conn.calls)
}

func TestColumnarPushError(t *testing.T) {
	serverErr := errors.New("code: 252, message: Too many parts")
	conn := &insertInputConn{err: serverErr}
	e := newColumnarLogsExporterForTest(t, conn, true)

	err := e.pushLogsData(t.Context(), bareLogs(5))
	require.ErrorIs(t, err, serverErr)
	assert.EqualError(t, err, "logs insert failed: code: 252, message: Too many parts")
	assert.False(t, consumererror.IsPermanent(err), "insert errors are retried, as with the row-by-row insert")

	// The next insert holds only its own rows.
	conn.err = nil
	require.NoError(t, e.pushLogsData(t.Context(), bareLogs(2)))
	require.Len(t, conn.calls, 2)
	assert.Equal(t, 2, conn.calls[1].rows)
}

// The pushes that run at once each take a block, which later pushes reuse:
// up to num_consumers of them.
func TestColumnarPushReusesBlocks(t *testing.T) {
	const pushes = 3
	conn := &blockConn{blocks: map[proto.ColInput]bool{}}
	e := newColumnarLogsExporterForTest(t, conn, true)
	for range 2 {
		conn.arrived.Add(pushes)
		var wg sync.WaitGroup
		for range pushes {
			wg.Go(func() { assert.NoError(t, e.pushLogsData(t.Context(), bareLogs(1))) })
		}
		wg.Wait()
	}
	assert.Len(t, conn.blocks, pushes)
}

// Shutdown releases the pooled blocks, also if the exporter did not start.
func TestColumnarShutdownReleasesBlocks(t *testing.T) {
	conn := &blockConn{blocks: map[proto.ColInput]bool{}}
	logsExp := newColumnarLogsExporterForTest(t, conn, true)
	tracesExp := newColumnarTracesExporterForTest(t, conn, false)
	push := func() {
		conn.arrived.Add(1)
		assert.NoError(t, logsExp.pushLogsData(t.Context(), bareLogs(1)))
		conn.arrived.Add(1)
		assert.NoError(t, tracesExp.pushTraceData(t.Context(), bareTraces(1)))
	}
	push()
	require.NoError(t, logsExp.shutdown(t.Context()))
	require.NoError(t, tracesExp.shutdown(t.Context()))
	push() // gets new blocks
	assert.Len(t, conn.blocks, 4)
	assert.NoError(t, newTracesColumnarExporter(zap.NewNop(), withDefaultConfig()).shutdown(t.Context()))
}

// blockConn records the blocks of InsertInput calls, which return when the
// number of calls added to arrived have all arrived.
type blockConn struct {
	driver.Conn
	arrived sync.WaitGroup
	mu      sync.Mutex
	blocks  map[proto.ColInput]bool // by their first column
}

func (*blockConn) Close() error { return nil }

func (c *blockConn) InsertInput(_ context.Context, _ string, in proto.Input) error {
	c.mu.Lock()
	c.blocks[in[0].Data] = true
	c.mu.Unlock()
	c.arrived.Done()
	c.arrived.Wait()
	return nil
}

func TestColumnarPushTraces(t *testing.T) {
	conn := &insertInputConn{}
	e := newColumnarTracesExporterForTest(t, conn, false)

	require.NoError(t, e.pushTraceData(t.Context(), bareTraces(2)))
	require.Len(t, conn.calls, 1)
	assert.Equal(t, 2, conn.calls[0].rows)
	assert.Equal(t, "Links.Attributes", conn.calls[0].columns[len(conn.calls[0].columns)-1])

	conn.err = errors.New("boom")
	assert.EqualError(t, e.pushTraceData(t.Context(), bareTraces(1)), "traces insert failed: boom")
}

// Concurrent pushes never share a block, and a reused block sends exactly
// what a new one does.
func TestColumnarPushConcurrent(t *testing.T) {
	batches := []ptrace.Traces{edgeTraces(t), realisticTraces(200), distinctValueTraces(300)}
	want := make([][]byte, len(batches))
	for i, td := range batches {
		conn := &insertInputConn{}
		require.NoError(t, newColumnarTracesExporterForTest(t, conn, true).pushTraceData(t.Context(), td))
		want[i] = conn.calls[0].block
	}

	const goroutines, pushes = 8, 24
	conn := &insertInputConn{}
	e := newColumnarTracesExporterForTest(t, conn, true)
	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Go(func() {
			for i := range pushes {
				assert.NoError(t, e.pushTraceData(t.Context(), batches[(g+i)%len(batches)]))
			}
		})
	}
	wg.Wait()

	counts := make([]int, len(batches)+1) // the last one counts unexpected blocks
	for _, c := range conn.calls {
		i := slices.IndexFunc(want, func(w []byte) bool { return bytes.Equal(w, c.block) })
		if i < 0 {
			i = len(batches)
		}
		counts[i]++
	}
	const each = goroutines * pushes / 3
	assert.Equal(t, []int{each, each, each, 0}, counts)
}

// The parity tests push the same batches through the row-by-row exporter and
// the columnar exporter, one of each for all batches, and compare what both
// would send.

func TestColumnarLogsParity(t *testing.T) {
	edge := edgeLogs(t)
	batches := []struct {
		name string
		ld   plog.Logs
	}{
		{"edge", edge},
		{"bare", bareLogs(3)},
		{"realistic", realisticLogs(1000)},
		{"UInt16 keys", distinctValueLogs(257)},
		{"UInt32 keys", distinctValueLogs(65_537)},
		{"edge again", edge},
	}
	for _, eventName := range []bool{true, false} {
		batch := &recordingBatch{}
		rowByRow := newLogsExporter(zap.NewNop(), withDefaultConfig())
		rowByRow.db = recordingConn{batch: batch}
		rowByRow.schemaFeatures.EventName = eventName
		require.NoError(t, rowByRow.renderInsertLogsSQL())
		conn := &insertInputConn{}
		columnarExp := newColumnarLogsExporterForTest(t, conn, eventName)
		in := columnar.NewLogsBlock(columnar.LogsFeatures{EventName: eventName}).Input()

		for _, tc := range batches {
			if !eventName && tc.name != "edge" {
				continue // only the EventName column differs
			}
			t.Run(fmt.Sprintf("%s/EventName=%t", tc.name, eventName), func(t *testing.T) {
				batch.rows = nil
				conn.calls = nil
				require.NoError(t, rowByRow.pushLogsData(t.Context(), tc.ld))
				require.NoError(t, columnarExp.pushLogsData(t.Context(), tc.ld))
				require.Len(t, conn.calls, 1)
				assertSameBlock(t, rowByRow.insertSQL, in, batch.rows, conn.calls[0])
			})
		}
	}
}

func TestColumnarTracesParity(t *testing.T) {
	edge := edgeTraces(t)
	batches := []struct {
		name string
		td   ptrace.Traces
	}{
		{"edge", edge},
		{"bare", bareTraces(3)},
		{"realistic", realisticTraces(1000)},
		{"UInt16 keys", distinctValueTraces(257)},
		{"UInt32 keys", distinctValueTraces(65_537)},
		{"edge again", edge},
	}
	for _, scopeAttributes := range []bool{true, false} {
		batch := &recordingBatch{}
		rowByRow := newTracesExporter(zap.NewNop(), withDefaultConfig())
		rowByRow.db = recordingConn{batch: batch}
		rowByRow.schemaFeatures.ScopeAttributes = scopeAttributes
		rowByRow.renderInsertTracesSQL()
		conn := &insertInputConn{}
		columnarExp := newColumnarTracesExporterForTest(t, conn, scopeAttributes)
		in := columnar.NewTracesBlock(columnar.TracesFeatures{ScopeAttributes: scopeAttributes}).Input()

		for _, tc := range batches {
			if !scopeAttributes && tc.name != "edge" {
				continue // only the ScopeAttributes column differs
			}
			t.Run(fmt.Sprintf("%s/ScopeAttributes=%t", tc.name, scopeAttributes), func(t *testing.T) {
				batch.rows = nil
				conn.calls = nil
				require.NoError(t, rowByRow.pushTraceData(t.Context(), tc.td))
				require.NoError(t, columnarExp.pushTraceData(t.Context(), tc.td))
				require.Len(t, conn.calls, 1)
				assertSameBlock(t, rowByRow.insertSQL, in, batch.rows, conn.calls[0])
			})
		}
	}
}

// assertSameBlock checks that rows, which the row-by-row exporter appended for
// insertSQL, hold the same values as the block of call. in names the columns
// and their types in the table.
func assertSameBlock(t *testing.T, insertSQL string, in proto.Input, rows [][]any, call insertInputCall) {
	t.Helper()
	names, _ := insertColumnsAndPositions(t, insertSQL)
	require.Equal(t, names, call.columns, "INSERT column lists")
	want, got := decodeBlock(t, encodeRows(t, in, rows), in), decodeBlock(t, call.block, in)
	for i, c := range in {
		require.Lenf(t, got[i], len(want[i]), "%s: rows", c.Name)
		for r := range want[i] {
			require.Equalf(t, want[i][r], got[i][r], "%s: row %d", c.Name, r)
		}
	}
}

// encodeRows encodes rows as a Native block of the columns of in, with
// clickhouse-go's columns as the driver's batch does.
func encodeRows(tb testing.TB, in proto.Input, rows [][]any) []byte {
	tb.Helper()
	blk := clickhouseproto.NewBlock()
	for _, c := range in {
		require.NoError(tb, blk.AddColumn(c.Name, column.Type(c.Data.Type())))
	}
	for _, row := range rows {
		require.NoError(tb, blk.Append(row...))
	}
	var buf proto.Buffer
	require.NoError(tb, blk.Encode(&buf, 0))
	return buf.Buf
}

// decodeBlock reads a Native block of the columns of in with ch-go's readers.
// Maps are read as key-value slices, so that order and duplicate keys count.
func decodeBlock(t *testing.T, data []byte, in proto.Input) [][]any {
	t.Helper()
	res := make(proto.Results, len(in))
	for i, c := range in {
		res[i] = proto.ResultColumn{Name: c.Name, Data: resultColumn(t, string(c.Data.Type()))}
	}
	var blk proto.Block
	require.NoError(t, blk.DecodeRawBlock(proto.NewReader(bytes.NewReader(data)), 0, res))
	out := make([][]any, len(res))
	for i, c := range res {
		for r := range blk.Rows {
			out[i] = append(out[i], rowOf(c.Data, r))
		}
	}
	return out
}

func resultColumn(t *testing.T, typ string) proto.ColResult {
	dateTime := func() *proto.ColDateTime64 { return new(proto.ColDateTime64).WithPrecision(proto.PrecisionNano) }
	attributes := func() *proto.ColMap[string, string] {
		return proto.NewMap[string, string](new(proto.ColStr).LowCardinality(), new(proto.ColStr))
	}
	switch typ {
	case "String":
		return new(proto.ColStr)
	case "LowCardinality(String)":
		return new(proto.ColStr).LowCardinality()
	case "UInt8":
		return new(proto.ColUInt8)
	case "UInt64":
		return new(proto.ColUInt64)
	case "DateTime64(9)":
		return dateTime()
	case "Map(LowCardinality(String), String)":
		return attributes()
	case "Array(DateTime64(9))":
		return proto.NewArray[time.Time](dateTime())
	case "Array(String)":
		return new(proto.ColStr).Array()
	case "Array(LowCardinality(String))":
		return proto.NewArray[string](new(proto.ColStr).LowCardinality())
	case "Array(Map(LowCardinality(String), String))":
		return proto.NewArray[map[string]string](attributes())
	}
	t.Fatalf("no reader for %s", typ)
	return nil
}

func rowOf(c proto.ColResult, i int) any {
	switch c := c.(type) {
	case *proto.ColStr:
		return c.Row(i)
	case *proto.ColLowCardinality[string]:
		return c.Row(i)
	case *proto.ColUInt8:
		return c.Row(i)
	case *proto.ColUInt64:
		return c.Row(i)
	case *proto.ColDateTime64:
		return c.Data[i]
	case *proto.ColMap[string, string]:
		return c.RowKV(i)
	case *proto.ColArr[time.Time]:
		return c.Row(i)
	case *proto.ColArr[string]:
		return c.Row(i)
	case *proto.ColArr[map[string]string]:
		start := 0
		if i > 0 {
			start = int(c.Offsets[i-1])
		}
		var maps []any
		for j := start; j < int(c.Offsets[i]); j++ {
			maps = append(maps, rowOf(c.Data, j))
		}
		return maps
	}
	panic(fmt.Sprintf("no row of %T", c))
}

// encodingConn encodes the columns of InsertInput one at a time into a reused
// buffer, as the driver does, and drops them.
type encodingConn struct {
	driver.Conn
	buf proto.Buffer
}

func (c *encodingConn) InsertInput(_ context.Context, _ string, in proto.Input) error {
	for _, col := range in {
		if p, ok := col.Data.(proto.Preparable); ok {
			if err := p.Prepare(); err != nil {
				return err
			}
		}
		if s, ok := col.Data.(proto.StateEncoder); ok {
			s.EncodeState(&c.buf)
		}
		col.Data.EncodeColumn(&c.buf)
		c.buf.Reset()
	}
	return nil
}

// BenchmarkColumnarInsert compares the row-by-row and the columnar exporter,
// pushing batches of benchRows rows of several shapes, each up to a Native
// block: the rows that the row-by-row exporter appends are encoded with
// clickhouse-go's columns, as the driver's batch does (recordingBatch adds a
// copy of each row). The columnar exporter reuses the blocks of its pool.
func BenchmarkColumnarInsert(b *testing.B) {
	type shape struct {
		name                         string
		attrs, resAttrs, perResource int
	}
	for _, vary := range []bool{false, true} {
		variant := map[bool]string{false: "fixed", true: "varied"}[vary]
		for _, s := range []shape{{"wide", 196, 43, 1}, {"typical", 15, 6, 50}} {
			b.Run("logs/"+s.name+"/"+variant, func(b *testing.B) {
				ld := benchLogs(b, s.attrs, s.resAttrs, s.perResource, vary)
				batch := &recordingBatch{}
				rowByRow := newLogsExporter(zap.NewNop(), withDefaultConfig())
				rowByRow.db = recordingConn{batch: batch}
				rowByRow.schemaFeatures.EventName = true
				require.NoError(b, rowByRow.renderInsertLogsSQL())
				columnarExp := newColumnarLogsExporterForTest(b, &encodingConn{}, true)
				benchInsert(b, columnar.NewLogsBlock(columnar.LogsFeatures{EventName: true}).Input(), batch,
					func(ctx context.Context) error { return rowByRow.pushLogsData(ctx, ld) },
					func(ctx context.Context) error { return columnarExp.pushLogsData(ctx, ld) })
			})
		}
		for _, s := range []shape{{"narrow", 4, 43, 8}, {"typical", 15, 10, 50}} {
			b.Run("traces/"+s.name+"/"+variant, func(b *testing.B) {
				td := benchTraces(b, s.attrs, s.resAttrs, s.perResource, s.name == "typical", vary)
				batch := &recordingBatch{}
				rowByRow := newTracesExporter(zap.NewNop(), withDefaultConfig())
				rowByRow.db = recordingConn{batch: batch}
				rowByRow.schemaFeatures.ScopeAttributes = true
				rowByRow.renderInsertTracesSQL()
				columnarExp := newColumnarTracesExporterForTest(b, &encodingConn{}, true)
				benchInsert(b, columnar.NewTracesBlock(columnar.TracesFeatures{ScopeAttributes: true}).Input(), batch,
					func(ctx context.Context) error { return rowByRow.pushTraceData(ctx, td) },
					func(ctx context.Context) error { return columnarExp.pushTraceData(ctx, td) })
			})
		}
	}
}

// benchInsert runs the pushes of BenchmarkColumnarInsert. rowByRow appends to
// batch the rows that are encoded as the columns of in.
func benchInsert(b *testing.B, in proto.Input, batch *recordingBatch, rowByRow, columnarPush func(context.Context) error) {
	b.Run("row-by-row", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			batch.rows = batch.rows[:0]
			require.NoError(b, rowByRow(b.Context()))
			encodeRows(b, in, batch.rows)
		}
	})
	b.Run("columnar", func(b *testing.B) {
		require.NoError(b, columnarPush(b.Context())) // fills the pool
		b.ReportAllocs()
		for b.Loop() {
			require.NoError(b, columnarPush(b.Context()))
		}
	})
}

// BenchmarkColumnarInsertConcurrent pushes batches of ten times benchRows
// typical log records from four goroutines at once, with a garbage collection
// between rounds, as the rest of a collector causes between slow pushes of
// large batches. blocks/push is the share of pushes that found no block in
// the pool.
func BenchmarkColumnarInsertConcurrent(b *testing.B) {
	const goroutines = 4
	ld := plog.NewLogs()
	for range 10 {
		benchLogs(b, 15, 6, 50, false).ResourceLogs().MoveAndAppendTo(ld.ResourceLogs())
	}
	conn := sharedEncodingConn{conns: make(chan *encodingConn, goroutines)}
	for range goroutines {
		conn.conns <- &encodingConn{}
	}
	e := newColumnarLogsExporterForTest(b, conn, true)
	var mu sync.Mutex
	created := 0
	e.columnar.pool = columnar.NewPool(concurrentPushes(e.cfg), func() *columnar.LogsBlock {
		mu.Lock()
		defer mu.Unlock()
		created++
		return columnar.NewLogsBlock(columnar.LogsFeatures{EventName: true})
	})
	round := func() {
		var wg sync.WaitGroup
		for range goroutines {
			wg.Go(func() { assert.NoError(b, e.pushLogsData(b.Context(), ld)) })
		}
		wg.Wait()
		b.StopTimer()
		runtime.GC()
		b.StartTimer()
	}

	round() // fills the pool
	created, rounds := 0, 0
	var start, end runtime.MemStats
	runtime.ReadMemStats(&start)
	for b.Loop() {
		round()
		rounds++
	}
	runtime.ReadMemStats(&end)
	pushes := float64(rounds * goroutines)
	b.ReportMetric(float64(created)/pushes, "blocks/push")
	b.ReportMetric(float64(end.TotalAlloc-start.TotalAlloc)/pushes/float64(ld.LogRecordCount()), "B/row")
}

// sharedEncodingConn lends each concurrent InsertInput one of its conns.
type sharedEncodingConn struct {
	driver.Conn
	conns chan *encodingConn
}

func (c sharedEncodingConn) InsertInput(ctx context.Context, query string, in proto.Input) error {
	conn := <-c.conns
	defer func() { c.conns <- conn }()
	return conn.InsertInput(ctx, query, in)
}

const benchRows = 5000

// putBenchAttributes puts n attributes, out of key order, with values of a few
// dozen bytes. If vary, attribute row%n is left out, so that the maps of
// consecutive rows have different keys.
func putBenchAttributes(m pcommon.Map, prefix string, n int, vary bool, row int) {
	for i := range n {
		j := (i * 37) % n
		if vary && j == row%n {
			continue
		}
		key := fmt.Sprintf("%s.attribute.%03d", prefix, j)
		if j%4 == 3 {
			m.PutInt(key, int64(j*1_000_003))
		} else {
			m.PutStr(key, fmt.Sprintf("value-%03d-of-some-forty-bytes-in-length", j))
		}
	}
}

// benchLogs returns benchRows log records with attrs attributes each, in
// resources of perResource records with resAttrs attributes. Without vary,
// all maps of a column have the same keys in the same order, and the resources
// are the same. They are unmarshaled from OTLP, as the receiver does.
func benchLogs(tb testing.TB, attrs, resAttrs, perResource int, vary bool) plog.Logs {
	ld := plog.NewLogs()
	var records plog.LogRecordSlice
	for i := range benchRows {
		if i%perResource == 0 {
			rl := ld.ResourceLogs().AppendEmpty()
			putBenchAttributes(rl.Resource().Attributes(), "resource", resAttrs, vary, i/perResource)
			sl := rl.ScopeLogs().AppendEmpty()
			sl.Scope().SetName("io.opentelemetry.bench")
			sl.Scope().Attributes().PutStr("library.language", "go")
			records = sl.LogRecords()
		}
		r := records.AppendEmpty()
		r.SetTimestamp(testTimestamp + pcommon.Timestamp(i))
		r.SetSeverityNumber(plog.SeverityNumberInfo)
		r.SetSeverityText("INFO")
		r.SetTraceID([16]byte{1, 2, byte(i), byte(i >> 8)})
		r.SetSpanID([8]byte{3, 4, byte(i), byte(i >> 8)})
		r.Body().SetStr(fmt.Sprintf("request %05d done in 12 ms", i))
		putBenchAttributes(r.Attributes(), "log", attrs, vary, i)
	}
	data, err := (&plog.ProtoMarshaler{}).MarshalLogs(ld)
	require.NoError(tb, err)
	ld, err = (&plog.ProtoUnmarshaler{}).UnmarshalLogs(data)
	require.NoError(tb, err)
	return ld
}

// benchTraces returns benchRows spans like benchLogs. With eventsAndLinks,
// every fourth span has two events and every tenth span a link.
func benchTraces(tb testing.TB, attrs, resAttrs, perResource int, eventsAndLinks, vary bool) ptrace.Traces {
	td := ptrace.NewTraces()
	var spans ptrace.SpanSlice
	for i := range benchRows {
		if i%perResource == 0 {
			rs := td.ResourceSpans().AppendEmpty()
			putBenchAttributes(rs.Resource().Attributes(), "resource", resAttrs, vary, i/perResource)
			ss := rs.ScopeSpans().AppendEmpty()
			ss.Scope().SetName("io.opentelemetry.bench")
			ss.Scope().Attributes().PutStr("library.language", "go")
			spans = ss.Spans()
		}
		s := spans.AppendEmpty()
		start := testTimestamp + pcommon.Timestamp(i)
		s.SetStartTimestamp(start)
		s.SetEndTimestamp(start + 1_000_000)
		s.SetTraceID([16]byte{1, 2, byte(i), byte(i >> 8)})
		s.SetSpanID([8]byte{3, 4, byte(i), byte(i >> 8)})
		s.SetParentSpanID([8]byte{5, 6, byte(i), byte(i >> 8)})
		s.SetName(fmt.Sprintf("GET /api/resource/%d", i%10))
		s.SetKind(ptrace.SpanKindServer)
		s.Status().SetCode(ptrace.StatusCodeOk)
		putBenchAttributes(s.Attributes(), "span", attrs, vary, i)
		if eventsAndLinks && i%4 == 0 {
			for e := range 2 {
				event := s.Events().AppendEmpty()
				event.SetTimestamp(start + pcommon.Timestamp(e))
				event.SetName("exception")
				putBenchAttributes(event.Attributes(), "event", 3, vary, i/2+e)
			}
		}
		if eventsAndLinks && i%10 == 0 {
			link := s.Links().AppendEmpty()
			link.SetTraceID([16]byte{7, 8, byte(i)})
			link.SetSpanID([8]byte{9, 10, byte(i)})
			putBenchAttributes(link.Attributes(), "link", 2, vary, i/10)
		}
	}
	data, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(td)
	require.NoError(tb, err)
	td, err = (&ptrace.ProtoUnmarshaler{}).UnmarshalTraces(data)
	require.NoError(tb, err)
	return td
}

// The test data below is shared with the integration tests.

var testTimestamp = pcommon.Timestamp(1_703_498_029_000_000_000)

// putEdgeAttributes adds a value of every type and awkward keys and strings.
func putEdgeAttributes(m pcommon.Map) {
	m.PutStr("str", "value")
	m.PutStr("", "empty key")
	m.PutStr("empty.value", "")
	m.PutStr("unicode.ключ", "значение 🙂👍🏽")
	m.PutStr("invalid.utf8", "\xff\xfe\x00raw")
	m.PutStr("\xffinvalid.key", "x")
	m.PutStr("quotes", "'\"\\\t\n")
	m.PutInt("int", -42)
	m.PutInt("int.min", math.MinInt64)
	m.PutInt("int.max", math.MaxInt64)
	m.PutDouble("double", 1.0/3)
	m.PutDouble("double.whole", 2)
	m.PutDouble("double.small", 1e-7)
	m.PutDouble("double.big", 1e21)
	m.PutDouble("double.nan", math.NaN())
	m.PutDouble("double.inf", math.Inf(-1))
	m.PutDouble("double.negzero", math.Copysign(0, -1))
	m.PutBool("bool", true)
	m.PutBool("bool.false", false)
	m.PutEmpty("empty")
	m.PutEmptyBytes("bytes").FromRaw([]byte{0, 1, 2, 250})
	s := m.PutEmptySlice("slice")
	s.AppendEmpty().SetStr("a<b>&c")
	s.AppendEmpty().SetDouble(0.5)
	nested := m.PutEmptyMap("map")
	nested.PutStr("k", "v")
	nested.PutEmptySlice("empty.slice")
}

// putWideAttributes adds n string, int and bool attributes.
func putWideAttributes(m pcommon.Map, prefix string, n int) {
	for i := range n {
		key := fmt.Sprintf("%s.%03d", prefix, (i*37)%n) // not in key order
		switch i % 3 {
		case 0:
			m.PutStr(key, fmt.Sprintf("value-%d", i))
		case 1:
			m.PutInt(key, int64(i))
		default:
			m.PutBool(key, i%2 == 0)
		}
	}
}

// putAttributes fills m with one of several attribute sets, chosen by i.
func putAttributes(m pcommon.Map, i int) {
	switch i % 5 {
	case 0: // empty
	case 1:
		putEdgeAttributes(m)
	case 2:
		putWideAttributes(m, "wide", 100)
	case 3:
		m.PutStr("k", "v")
	default:
		m.PutInt("int", int64(i))
		m.PutDouble("double", float64(i)/7)
	}
}

// setEdgeValue sets v to a value of a type chosen by i.
func setEdgeValue(v pcommon.Value, i int) {
	switch i % 9 {
	case 0:
		v.SetStr("GET /api 🙂")
	case 1:
		v.SetStr("\xff\xfe")
	case 2:
		v.SetInt(-7)
	case 3:
		v.SetDouble(-1.25e-9)
	case 4:
		v.SetBool(false)
	case 5:
		v.SetEmptyBytes().FromRaw([]byte("raw"))
	case 6:
		putEdgeAttributes(v.SetEmptyMap())
	case 7:
		v.SetEmptySlice().AppendEmpty().SetStr("x")
	default: // empty
	}
}

// withDuplicates returns a map holding kvs (key, value, key, value, ...) in
// order, duplicates included. pdata's Put methods overwrite existing keys,
// but its unmarshalers keep duplicates as received.
func withDuplicates(tb testing.TB, kvs ...string) pcommon.Map {
	tb.Helper()
	var attrs []map[string]any
	for i := 0; i < len(kvs); i += 2 {
		attrs = append(attrs, map[string]any{"key": kvs[i], "value": map[string]any{"stringValue": kvs[i+1]}})
	}
	doc, err := json.Marshal(map[string]any{"resourceLogs": []any{map[string]any{"resource": map[string]any{"attributes": attrs}}}})
	require.NoError(tb, err)
	ld, err := (&plog.JSONUnmarshaler{}).UnmarshalLogs(doc)
	require.NoError(tb, err)
	m := ld.ResourceLogs().At(0).Resource().Attributes()
	require.Equal(tb, len(kvs)/2, m.Len(), "duplicates were dropped")
	return m
}

// duplicateKeys returns 40 entries over 5 keys in random order.
func duplicateKeys(seed uint64) []string {
	r := rand.New(rand.NewPCG(seed, seed))
	kvs := make([]string, 0, 80)
	for i := range 40 {
		kvs = append(kvs, fmt.Sprintf("k%d", r.IntN(5)), fmt.Sprintf("v%02d", i))
	}
	return kvs
}

// edgeLogs returns logs with awkward values in every column.
func edgeLogs(tb testing.TB) plog.Logs {
	ld := plog.NewLogs()

	// A resource without scopes and a scope without records add no rows.
	ld.ResourceLogs().AppendEmpty().Resource().Attributes().PutStr("service.name", "no-scopes")
	ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().Scope().SetName("no-records")

	rl := ld.ResourceLogs().AppendEmpty()
	rl.SetSchemaUrl("https://opentelemetry.io/schemas/1.4.0")
	rl.Resource().Attributes().PutStr("service.name", "edge-service")
	putEdgeAttributes(rl.Resource().Attributes())
	putWideAttributes(rl.Resource().Attributes(), "res", 40)
	sl := rl.ScopeLogs().AppendEmpty()
	sl.SetSchemaUrl("https://opentelemetry.io/schemas/1.7.0")
	sl.Scope().SetName("edge-scope-\xff")
	sl.Scope().SetVersion("1.2.3")
	putEdgeAttributes(sl.Scope().Attributes())
	for i := range 45 {
		r := sl.LogRecords().AppendEmpty()
		ts := testTimestamp + pcommon.Timestamp(i)
		switch i % 4 {
		case 0:
			r.SetTimestamp(ts)
		case 1:
			r.SetObservedTimestamp(ts) // used when Timestamp is unset
		case 2:
			r.SetTimestamp(ts)
			r.SetObservedTimestamp(ts + 1)
		default: // neither
		}
		setEdgeValue(r.Body(), i)
		putAttributes(r.Attributes(), i)
		if i%3 != 0 {
			r.SetTraceID([16]byte{1, 2, 3, byte(i), 0xff})
			r.SetSpanID([8]byte{4, 5, 6, byte(i)})
		}
		r.SetFlags(plog.LogRecordFlags(i % 2))
		r.SetSeverityNumber(plog.SeverityNumber(i % 25))
		if i%7 != 0 {
			r.SetSeverityText(fmt.Sprintf("sev-%d", i%4))
		}
		if i%2 == 0 {
			r.SetEventName([]string{"event", "", "\xff"}[i%3])
		}
	}
	// Values that do not fit UInt8, and a timestamp that wraps around.
	r := sl.LogRecords().AppendEmpty()
	r.SetFlags(0x1ff)
	r.SetSeverityNumber(-1)
	r.SetTimestamp(math.MaxUint64)

	// Scope with nothing set.
	rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("empty scope")

	// Resource with nothing set.
	ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("empty resource")

	// Resource whose service.name is not a string.
	rl = ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutInt("service.name", 42)
	sl = rl.ScopeLogs().AppendEmpty()
	sl.Scope().SetName("int-service-scope")
	for i := range 3 {
		r := sl.LogRecords().AppendEmpty()
		r.SetTimestamp(testTimestamp)
		r.Body().SetStr(fmt.Sprintf("record %d", i))
	}

	// Duplicate keys, in maps of up to 12 and of more than 12 entries, which
	// slices.SortFunc sorts with different algorithms.
	rl = ld.ResourceLogs().AppendEmpty()
	withDuplicates(tb, "service.name", "dup-1", "r", "2", "r", "1", "service.name", "dup-2").CopyTo(rl.Resource().Attributes())
	sl = rl.ScopeLogs().AppendEmpty()
	withDuplicates(tb, duplicateKeys(1)...).CopyTo(sl.Scope().Attributes())
	withDuplicates(tb, "z", "2", "z", "1", "a", "0").CopyTo(sl.LogRecords().AppendEmpty().Attributes())
	withDuplicates(tb, duplicateKeys(2)...).CopyTo(sl.LogRecords().AppendEmpty().Attributes())
	return ld
}

// edgeTraces returns traces with awkward values in every column.
func edgeTraces(tb testing.TB) ptrace.Traces {
	td := ptrace.NewTraces()

	// A resource without scopes and a scope without spans add no rows.
	td.ResourceSpans().AppendEmpty().Resource().Attributes().PutStr("service.name", "no-scopes")
	td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Scope().SetName("no-spans")

	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "edge-service")
	putEdgeAttributes(rs.Resource().Attributes())
	putWideAttributes(rs.Resource().Attributes(), "res", 40)
	ss := rs.ScopeSpans().AppendEmpty()
	ss.Scope().SetName("edge-scope-\xff")
	ss.Scope().SetVersion("1.2.3")
	putEdgeAttributes(ss.Scope().Attributes())
	for i := range 30 {
		s := ss.Spans().AppendEmpty()
		if i%6 != 0 {
			s.SetName([]string{"日本語のスパン", "span \xff", "span-2", "span-3", "span-4"}[i%5])
		}
		s.SetKind(ptrace.SpanKind(i % 7)) // 6 is not a kind
		if i%4 != 0 {
			s.SetTraceID([16]byte{1, 2, 3, byte(i), 0xff})
			s.SetSpanID([8]byte{4, 5, 6, byte(i)})
		}
		if i%2 == 0 {
			s.SetParentSpanID([8]byte{7, 8, 9, byte(i)})
		}
		if i%3 == 0 {
			s.TraceState().FromRaw("vendor=ünicode,other=b")
		}
		start := testTimestamp + pcommon.Timestamp(i)
		switch i {
		case 7: // ends before it starts: the duration wraps around
			s.SetStartTimestamp(start)
			s.SetEndTimestamp(start - 1)
		case 8: // no start
			s.SetEndTimestamp(start)
		default:
			s.SetStartTimestamp(start)
			s.SetEndTimestamp(start + pcommon.Timestamp(i*1_000_000))
		}
		s.Status().SetCode(ptrace.StatusCode(i % 4)) // 3 is not a code
		if i%3 == 2 {
			s.Status().SetMessage(fmt.Sprintf("échec ✗ %d", i))
		}
		putAttributes(s.Attributes(), i)

		events, links := 0, 0
		switch i % 10 {
		case 0:
			events, links = 50, 50
		case 1:
			events = 1
		case 2:
			links = 1
		}
		for e := range events {
			event := s.Events().AppendEmpty()
			if e%5 != 0 {
				event.SetTimestamp(start + pcommon.Timestamp(e))
				event.SetName(fmt.Sprintf("event-%d", e%4))
			}
			putAttributes(event.Attributes(), e)
		}
		for l := range links {
			link := s.Links().AppendEmpty()
			if l%4 != 0 {
				link.SetTraceID([16]byte{9, byte(l)})
				link.SetSpanID([8]byte{8, byte(l)})
			}
			if l%3 == 0 {
				link.TraceState().FromRaw("k=v")
			}
			putAttributes(link.Attributes(), l)
		}
	}
	// Scope with nothing set.
	ss = rs.ScopeSpans().AppendEmpty()
	ss.Spans().AppendEmpty().SetName("empty scope")

	// Resource with nothing set.
	td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty().SetName("empty resource")

	// Resource whose service.name is not a string.
	rs = td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutBool("service.name", true)
	s := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	s.SetName("bool service")
	s.SetStartTimestamp(testTimestamp)

	// Duplicate keys, in maps of up to 12 and of more than 12 entries.
	rs = td.ResourceSpans().AppendEmpty()
	withDuplicates(tb, "service.name", "dup-1", "r", "2", "r", "1", "service.name", "dup-2").CopyTo(rs.Resource().Attributes())
	ss = rs.ScopeSpans().AppendEmpty()
	withDuplicates(tb, "s", "2", "s", "1").CopyTo(ss.Scope().Attributes())
	s = ss.Spans().AppendEmpty()
	withDuplicates(tb, duplicateKeys(3)...).CopyTo(s.Attributes())
	withDuplicates(tb, "x", "1", "x", "2").CopyTo(s.Events().AppendEmpty().Attributes())
	withDuplicates(tb, duplicateKeys(4)...).CopyTo(s.Events().AppendEmpty().Attributes())
	withDuplicates(tb, "y", "b", "y", "a").CopyTo(s.Links().AppendEmpty().Attributes())
	withDuplicates(tb, "z", "2", "z", "1", "a", "0").CopyTo(ss.Spans().AppendEmpty().Attributes())
	return td
}

// bareLogs returns n records without attributes, so that the Map columns of
// the block have no elements at all.
func bareLogs(n int) plog.Logs {
	ld := plog.NewLogs()
	records := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
	for i := range n {
		records.AppendEmpty().Body().SetInt(int64(i))
	}
	return ld
}

// bareTraces returns n spans without attributes, events or links, so that the
// Map and Nested columns of the block have no elements at all.
func bareTraces(n int) ptrace.Traces {
	td := ptrace.NewTraces()
	spans := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans()
	for i := range n {
		spans.AppendEmpty().SetName(fmt.Sprintf("bare-%d", i))
	}
	return td
}

// distinctKeys returns how many keys each record or span of a batch with n
// distinct keys gets, and how many records or spans the batch has. Up to
// 1,000, each has one key, so that per-row LowCardinality columns also have n
// distinct values.
func distinctKeys(n int) (perRow, rows int) {
	perRow = 1
	if n > 1000 {
		perRow = 64
	}
	return perRow, (n + perRow - 1) / perRow
}

// distinctValueLogs returns logs with n distinct log attribute keys and n
// distinct resource attribute keys, which sets the width of the
// LowCardinality indexes of the block. Each record has its own resource.
func distinctValueLogs(n int) plog.Logs {
	perRow, rows := distinctKeys(n)
	ld := plog.NewLogs()
	for i := range rows {
		rl := ld.ResourceLogs().AppendEmpty()
		res := rl.Resource().Attributes()
		res.PutStr("service.name", fmt.Sprintf("service-%d", i))
		sl := rl.ScopeLogs().AppendEmpty()
		sl.Scope().SetName("scope")
		r := sl.LogRecords().AppendEmpty()
		r.SetTimestamp(testTimestamp + pcommon.Timestamp(i))
		r.SetSeverityText(fmt.Sprintf("sev-%d", i))
		r.Body().SetStr(fmt.Sprintf("body %d", i))
		for k := i * perRow; k < min((i+1)*perRow, n); k++ {
			r.Attributes().PutInt(fmt.Sprintf("key-%d", k), int64(k))
			if k < n-1 { // service.name is the n-th resource key
				res.PutStr(fmt.Sprintf("res-%d", k), "v")
			}
		}
	}
	return ld
}

// distinctValueTraces returns traces with n distinct span, event, link and
// resource attribute keys. Each span has its own resource, one event and one
// link.
func distinctValueTraces(n int) ptrace.Traces {
	perRow, rows := distinctKeys(n)
	td := ptrace.NewTraces()
	for i := range rows {
		rs := td.ResourceSpans().AppendEmpty()
		res := rs.Resource().Attributes()
		res.PutStr("service.name", fmt.Sprintf("service-%d", i))
		ss := rs.ScopeSpans().AppendEmpty()
		ss.Scope().SetName("scope")
		ss.Scope().Attributes().PutInt("scope-key", int64(i))
		start := testTimestamp + pcommon.Timestamp(i)
		s := ss.Spans().AppendEmpty()
		s.SetName(fmt.Sprintf("span-%d", i))
		s.SetTraceID([16]byte{byte(i), byte(i >> 8), byte(i >> 16), 1})
		s.SetSpanID([8]byte{byte(i), byte(i >> 8), byte(i >> 16), 1})
		s.SetStartTimestamp(start)
		s.SetEndTimestamp(start + 1000)
		event := s.Events().AppendEmpty()
		event.SetTimestamp(start)
		event.SetName(fmt.Sprintf("event-%d", i))
		link := s.Links().AppendEmpty()
		link.SetTraceID([16]byte{1, byte(i)})
		for k := i * perRow; k < min((i+1)*perRow, n); k++ {
			s.Attributes().PutInt(fmt.Sprintf("key-%d", k), int64(k))
			event.Attributes().PutStr(fmt.Sprintf("event-key-%d", k), "v")
			link.Attributes().PutStr(fmt.Sprintf("link-key-%d", k), "v")
			if k < n-1 { // service.name is the n-th resource key
				res.PutStr(fmt.Sprintf("res-%d", k), "v")
			}
		}
	}
	return td
}
