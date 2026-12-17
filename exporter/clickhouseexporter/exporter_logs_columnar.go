// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package clickhouseexporter // import "github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter"

import (
	"context"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter/internal/columnar"
)

// logsColumnarExporter is the Map logs exporter with the columnar insert of the
// exporter.clickhouse.columnarInsert feature gate. Start, schema detection and
// shutdown are those of logsExporter; shutdown also releases the pool.
type logsColumnarExporter struct {
	*logsExporter
	columnar *columnarInsert[*columnar.LogsBlock]
}

func newLogsColumnarExporter(logger *zap.Logger, cfg *Config) *logsColumnarExporter {
	return &logsColumnarExporter{logsExporter: newLogsExporter(logger, cfg)}
}

func (e *logsColumnarExporter) start(ctx context.Context, host component.Host) error {
	if err := e.logsExporter.start(ctx, host); err != nil {
		return err
	}

	return e.startColumnar()
}

func (e *logsColumnarExporter) shutdown(ctx context.Context) error {
	defer e.columnar.close()
	return e.logsExporter.shutdown(ctx)
}

// startColumnar sets up the columnar insert for the detected schema features.
func (e *logsColumnarExporter) startColumnar() (err error) {
	features := columnar.LogsFeatures{EventName: e.schemaFeatures.EventName}
	e.columnar, err = newColumnarInsert(e.db, e.cfg, e.cfg.LogsTableName,
		func() *columnar.LogsBlock { return columnar.NewLogsBlock(features) })
	return err
}

func (e *logsColumnarExporter) pushLogsData(ctx context.Context, ld plog.Logs) error {
	return e.columnar.push(ctx, e.logger, "logs", func(b *columnar.LogsBlock) { b.Append(ld) })
}
