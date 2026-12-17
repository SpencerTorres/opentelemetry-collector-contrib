// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package clickhouseexporter // import "github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter"

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter/internal/columnar"
	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter/internal/metadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter/internal/sqltemplates"
)

// columnarInsert inserts batches as columnar blocks, for the exporters selected
// by the exporter.clickhouse.columnarInsert feature gate. It is created once
// at start and is safe for concurrent use: each push takes its own block from
// the pool.
type columnarInsert[B columnar.Block] struct {
	db        driver.InputInserter
	pool      *columnar.Pool[B]
	insertSQL string
}

// newColumnarInsert returns the columnar insert for the table, which sends the
// columns of the blocks of newBlock. It fails if db cannot send columns.
func newColumnarInsert[B columnar.Block](db driver.Conn, cfg *Config, table string, newBlock func() B) (*columnarInsert[B], error) {
	inserter, ok := db.(driver.InputInserter)
	if !ok {
		return nil, fmt.Errorf("feature gate %s: the ClickHouse connection %T cannot insert columns",
			metadata.ExporterClickhouseColumnarInsertFeatureGate.ID(), db)
	}

	return &columnarInsert[B]{
		db:        inserter,
		pool:      columnar.NewPool(concurrentPushes(cfg), newBlock),
		insertSQL: renderColumnarInsertSQL(cfg.database(), table, newBlock().Input()),
	}, nil
}

// concurrentPushes returns how many pushes can run at once: the number of
// consumers of the sending queue. Without the queue, pushes run on the
// goroutines of the components before the exporter, however many there are;
// 10 is the default number of consumers, and the default limit of open
// connections of clickhouse-go, which then bounds concurrent inserts.
func concurrentPushes(cfg *Config) int {
	if q := cfg.QueueSettings.Get(); q != nil && q.NumConsumers > 0 {
		return q.NumConsumers
	}
	return 10
}

// close releases the pooled blocks of c, if it was set up.
func (c *columnarInsert[B]) close() {
	if c != nil {
		c.pool.Close()
	}
}

// push appends a batch to a block with appendBatch and inserts the block.
// signal names the data in errors and logs, as in the row-by-row exporters.
func (c *columnarInsert[B]) push(ctx context.Context, logger *zap.Logger, signal string, appendBatch func(B)) error {
	block := c.pool.Get()
	defer c.pool.Put(block)

	processStart := time.Now()
	appendBatch(block)
	rows := block.Rows()
	if rows == 0 {
		return nil
	}

	processDuration := time.Since(processStart)
	networkStart := time.Now()
	if err := c.db.InsertInput(ctx, c.insertSQL, block.Input()); err != nil {
		return fmt.Errorf("%s insert failed: %w", signal, err)
	}

	networkDuration := time.Since(networkStart)
	totalDuration := time.Since(processStart)
	logger.Debug("insert "+signal,
		zap.Int("records", rows),
		zap.String("process_cost", processDuration.String()),
		zap.String("network_cost", networkDuration.String()),
		zap.String("total_cost", totalDuration.String()))

	return nil
}

// renderColumnarInsertSQL returns the INSERT statement for the columns of in,
// with identifiers quoted as in the CREATE TABLE statements. InsertInput
// requires the column list, in the order of in.
func renderColumnarInsertSQL(database, table string, in proto.Input) string {
	columns := make([]string, len(in))
	for i, c := range in {
		columns[i] = sqltemplates.Ident(c.Name)
	}
	return fmt.Sprintf("INSERT INTO %s.%s (%s)", sqltemplates.Ident(database), sqltemplates.Ident(table), strings.Join(columns, ", "))
}
