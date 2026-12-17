// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build integration

package clickhouseexporter

import (
	"fmt"
	"sync"
	"testing"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap/zaptest"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter/internal"
	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter/internal/sqltemplates"
)

// testColumnarInsert checks, on each protocol, that the exporters of the
// exporter.clickhouse.columnarInsert feature gate store the same rows as the
// row-by-row exporters.
func testColumnarInsert(t *testing.T, endpoint string) {
	setColumnarInsertGate(t, true)

	t.Run("Logs", func(t *testing.T) { testColumnarLogsMatchRowByRow(t, endpoint, columnarCase{}) })
	t.Run("Traces", func(t *testing.T) { testColumnarTracesMatchRowByRow(t, endpoint, columnarCase{}) })
	t.Run("InsertError", func(t *testing.T) { testColumnarInsertError(t, endpoint) })
}

// testColumnarEncoding runs the cases that do not depend on the protocol,
// which sends the same blocks either way.
func testColumnarEncoding(t *testing.T, endpoint string) {
	setColumnarInsertGate(t, true)

	for _, tc := range []columnarCase{
		// Distinct value counts at the limits of the UInt8 and UInt16
		// LowCardinality index types: up to 256 and 65,536 values fit.
		{name: "dictionary widths", widths: []int{256, 257, 65_536, 65_537}},
		{name: "without optional column", withoutOptional: true},
		{name: "sync insert", syncInsert: true},
	} {
		t.Run("Logs/"+tc.name, func(t *testing.T) { testColumnarLogsMatchRowByRow(t, endpoint, tc) })
		t.Run("Traces/"+tc.name, func(t *testing.T) { testColumnarTracesMatchRowByRow(t, endpoint, tc) })
	}
	t.Run("Concurrent", func(t *testing.T) { testColumnarConcurrent(t, endpoint) })
	t.Run("OddTableName", func(t *testing.T) { testColumnarOddTableName(t, endpoint) })
}

// columnarCase varies the default parity test.
type columnarCase struct {
	name            string
	widths          []int // add batches with these numbers of distinct keys
	withoutOptional bool  // as if the table had no EventName or ScopeAttributes column
	syncInsert      bool
}

func withLogsTable(name string) func(*Config) {
	return func(cfg *Config) { cfg.LogsTableName = name }
}

func withTracesTable(name string) func(*Config) {
	return func(cfg *Config) { cfg.TracesTableName = name }
}

func newTestLogsColumnarExporter(t *testing.T, dsn string, fns ...func(*Config)) *logsColumnarExporter {
	exp, ok := newAnyLogsExporter(zaptest.NewLogger(t), withTestExporterConfig(fns...)(dsn)).(*logsColumnarExporter)
	require.True(t, ok, "the feature gate selects the columnar logs exporter")
	require.NoError(t, exp.start(t.Context(), nil))
	t.Cleanup(func() { _ = exp.shutdown(t.Context()) })
	return exp
}

func newTestTracesColumnarExporter(t *testing.T, dsn string, fns ...func(*Config)) *tracesColumnarExporter {
	exp, ok := newAnyTracesExporter(zaptest.NewLogger(t), withTestExporterConfig(fns...)(dsn)).(*tracesColumnarExporter)
	require.True(t, ok, "the feature gate selects the columnar traces exporter")
	require.NoError(t, exp.start(t.Context(), nil))
	t.Cleanup(func() { _ = exp.shutdown(t.Context()) })
	return exp
}

func truncateTables(t *testing.T, db driver.Conn, database string, tables ...string) {
	for _, table := range tables {
		require.NoError(t, db.Exec(t.Context(), fmt.Sprintf("TRUNCATE TABLE %q.%q", database, table)))
	}
}

// requireSameTables checks that two tables have the same columns, in the same
// order, and the same rows, comparing every column of each row (materialized
// and alias columns included) as one RowBinary string.
func requireSameTables(t *testing.T, db driver.Conn, database, want, got string) {
	t.Helper()

	wantColumns, err := internal.GetTableColumns(t.Context(), db, database, want)
	require.NoError(t, err)
	gotColumns, err := internal.GetTableColumns(t.Context(), db, database, got)
	require.NoError(t, err)
	require.Equal(t, wantColumns, gotColumns)

	ctx := clickhouse.Context(t.Context(), clickhouse.WithSettings(clickhouse.Settings{
		"asterisk_include_materialized_columns": 1,
		"asterisk_include_alias_columns":        1,
	}))
	// EXCEPT compares sets: count the copies of each row to compare multisets.
	rows := func(table string) string {
		return fmt.Sprintf("SELECT r, count() FROM (SELECT formatRow('RowBinary', *) AS r FROM %q.%q) GROUP BY r", database, table)
	}
	count := func(query string) uint64 {
		var n uint64
		require.NoError(t, db.QueryRow(ctx, query).Scan(&n))
		return n
	}

	wantRows := count(fmt.Sprintf("SELECT count() FROM %q.%q", database, want))
	require.Positive(t, wantRows)
	require.Equal(t, wantRows, count(fmt.Sprintf("SELECT count() FROM %q.%q", database, got)))
	require.Zero(t, count(fmt.Sprintf("SELECT count() FROM (%s EXCEPT %s)", rows(want), rows(got))), "rows of %s missing from %s", want, got)
	require.Zero(t, count(fmt.Sprintf("SELECT count() FROM (%s EXCEPT %s)", rows(got), rows(want))), "rows of %s missing from %s", got, want)
}

// pushBoth pushes batches 0 to n-1 with both push functions, which run at the
// same time and read the same pdata.
func pushBoth(t *testing.T, n int, pushA, pushB func(int) error) {
	t.Helper()
	var wg sync.WaitGroup
	for _, push := range []func(int) error{pushA, pushB} {
		wg.Go(func() {
			for i := range n {
				assert.NoError(t, push(i))
			}
		})
	}
	wg.Wait()
}

func testColumnarLogsMatchRowByRow(t *testing.T, endpoint string, tc columnarCase) {
	withAsync := func(cfg *Config) { cfg.AsyncInsert = !tc.syncInsert }
	rowByRow := newTestLogsExporter(t, endpoint, tc.withoutOptional, withAsync, withLogsTable("otel_logs_rowbyrow"))
	columnarExp := newTestLogsColumnarExporter(t, endpoint, withAsync, withLogsTable("otel_logs_columnar"))
	if tc.withoutOptional {
		// Both inserts leave the column out.
		columnarExp.schemaFeatures.EventName = false
		require.NoError(t, columnarExp.startColumnar())
	}
	database := columnarExp.cfg.database()
	truncateTables(t, columnarExp.db, database, "otel_logs_rowbyrow", "otel_logs_columnar")

	batches := []plog.Logs{edgeLogs(t), simpleLogs(100, false), simpleLogs(100, true), bareLogs(3)}
	for _, n := range tc.widths {
		batches = append(batches, distinctValueLogs(n))
	}
	pushBoth(t, len(batches),
		func(i int) error { return rowByRow.pushLogsData(t.Context(), batches[i]) },
		func(i int) error { return columnarExp.pushLogsData(t.Context(), batches[i]) })
	requireSameTables(t, columnarExp.db, database, "otel_logs_rowbyrow", "otel_logs_columnar")
}

func testColumnarTracesMatchRowByRow(t *testing.T, endpoint string, tc columnarCase) {
	withAsync := func(cfg *Config) { cfg.AsyncInsert = !tc.syncInsert }
	rowByRow := newTestTracesExporter(t, endpoint, tc.withoutOptional, withAsync, withTracesTable("otel_traces_rowbyrow"))
	columnarExp := newTestTracesColumnarExporter(t, endpoint, withAsync, withTracesTable("otel_traces_columnar"))
	if tc.withoutOptional {
		columnarExp.schemaFeatures.ScopeAttributes = false
		require.NoError(t, columnarExp.startColumnar())
	}
	database := columnarExp.cfg.database()
	truncateTables(t, columnarExp.db, database, "otel_traces_rowbyrow", "otel_traces_columnar")

	batches := []ptrace.Traces{edgeTraces(t), simpleTraces(100), bareTraces(3)}
	for _, n := range tc.widths {
		batches = append(batches, distinctValueTraces(n))
	}
	pushBoth(t, len(batches),
		func(i int) error { return rowByRow.pushTraceData(t.Context(), batches[i]) },
		func(i int) error { return columnarExp.pushTraceData(t.Context(), batches[i]) })
	requireSameTables(t, columnarExp.db, database, "otel_traces_rowbyrow", "otel_traces_columnar")
}

func testColumnarInsertError(t *testing.T, endpoint string) {
	for _, asyncInsert := range []bool{true, false} {
		t.Run(fmt.Sprintf("async_insert=%t", asyncInsert), func(t *testing.T) {
			const table = "otel_logs_constraint"
			columnarExp := newTestLogsColumnarExporter(t, endpoint, withLogsTable(table),
				func(cfg *Config) { cfg.AsyncInsert = asyncInsert })
			database := columnarExp.cfg.database()
			require.NoError(t, columnarExp.db.Exec(t.Context(), fmt.Sprintf(
				"ALTER TABLE %q.%q ADD CONSTRAINT IF NOT EXISTS body_not_boom CHECK Body != 'boom'", database, table,
			)))
			truncateTables(t, columnarExp.db, database, table)

			bad := distinctValueLogs(10)
			bad.ResourceLogs().At(3).ScopeLogs().At(0).LogRecords().At(0).Body().SetStr("boom")
			err := columnarExp.pushLogsData(t.Context(), bad)
			require.ErrorContains(t, err, "logs insert failed: ")
			require.ErrorContains(t, err, "code: 469") // VIOLATED_CONSTRAINT
			assert.False(t, consumererror.IsPermanent(err))

			require.NoError(t, columnarExp.pushLogsData(t.Context(), distinctValueLogs(20)))
			var rows uint64
			require.NoError(t, columnarExp.db.QueryRow(t.Context(),
				fmt.Sprintf("SELECT count() FROM %q.%q", database, table)).Scan(&rows))
			assert.Equal(t, uint64(20), rows)
		})
	}
}

func testColumnarConcurrent(t *testing.T, endpoint string) {
	rowByRow := newTestTracesExporter(t, endpoint, false, withTracesTable("otel_traces_concurrent_rowbyrow"))
	columnarExp := newTestTracesColumnarExporter(t, endpoint, withTracesTable("otel_traces_concurrent_columnar"))
	database := columnarExp.cfg.database()
	truncateTables(t, columnarExp.db, database, "otel_traces_concurrent_rowbyrow", "otel_traces_concurrent_columnar")

	const goroutines, pushes = 32, 2
	batches := make([]ptrace.Traces, goroutines*pushes)
	for i := range batches {
		if i%2 == 0 {
			batches[i] = edgeTraces(t)
		} else {
			batches[i] = distinctValueTraces(i)
		}
	}

	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Go(func() {
			for i := range pushes {
				assert.NoError(t, columnarExp.pushTraceData(t.Context(), batches[g*pushes+i]))
			}
		})
		wg.Go(func() {
			for i := range pushes {
				assert.NoError(t, rowByRow.pushTraceData(t.Context(), batches[g*pushes+i]))
			}
		})
	}
	wg.Wait()
	requireSameTables(t, columnarExp.db, database, "otel_traces_concurrent_rowbyrow", "otel_traces_concurrent_columnar")
}

// testColumnarOddTableName checks that the columnar inserts address the tables
// that the exporters create, for names that need quoting.
func testColumnarOddTableName(t *testing.T, endpoint string) {
	const logsTable, tracesTable = "otel.logs`odd name", "otel.traces`odd name"
	logsExp := newTestLogsColumnarExporter(t, endpoint, withLogsTable(logsTable))
	require.NoError(t, logsExp.pushLogsData(t.Context(), simpleLogs(10, false)))
	tracesExp := newTestTracesColumnarExporter(t, endpoint, withTracesTable(tracesTable))
	require.NoError(t, tracesExp.pushTraceData(t.Context(), simpleTraces(10)))
	for _, table := range []string{logsTable, tracesTable} {
		var rows uint64
		require.NoError(t, logsExp.db.QueryRow(t.Context(), fmt.Sprintf("SELECT count() FROM %s.%s",
			sqltemplates.Ident(logsExp.cfg.database()), sqltemplates.Ident(table))).Scan(&rows))
		assert.Equal(t, uint64(10), rows, table)
	}
}
