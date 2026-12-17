// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package clickhouseexporter // import "github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter"

import (
	"context"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter/internal/columnar"
)

// tracesColumnarExporter is the Map traces exporter with the columnar insert
// of the exporter.clickhouse.columnarInsert feature gate. Start, schema
// detection and shutdown are those of tracesExporter; shutdown also releases
// the pool.
type tracesColumnarExporter struct {
	*tracesExporter
	columnar *columnarInsert[*columnar.TracesBlock]
}

func newTracesColumnarExporter(logger *zap.Logger, cfg *Config) *tracesColumnarExporter {
	return &tracesColumnarExporter{tracesExporter: newTracesExporter(logger, cfg)}
}

func (e *tracesColumnarExporter) start(ctx context.Context, host component.Host) error {
	if err := e.tracesExporter.start(ctx, host); err != nil {
		return err
	}

	return e.startColumnar()
}

func (e *tracesColumnarExporter) shutdown(ctx context.Context) error {
	defer e.columnar.close()
	return e.tracesExporter.shutdown(ctx)
}

// startColumnar sets up the columnar insert for the detected schema features.
func (e *tracesColumnarExporter) startColumnar() (err error) {
	features := columnar.TracesFeatures{ScopeAttributes: e.schemaFeatures.ScopeAttributes}
	e.columnar, err = newColumnarInsert(e.db, e.cfg, e.cfg.TracesTableName,
		func() *columnar.TracesBlock { return columnar.NewTracesBlock(features) })
	return err
}

func (e *tracesColumnarExporter) pushTraceData(ctx context.Context, td ptrace.Traces) error {
	return e.columnar.push(ctx, e.logger, "traces", func(b *columnar.TracesBlock) { b.Append(td) })
}
