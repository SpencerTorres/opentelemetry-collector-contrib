// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package columnar

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter/internal/sqltemplates"
)

// The parity of the blocks with the exporter's row-by-row insert is tested in
// ../../exporter_columnar_test.go, through both exporters.

// encode returns b as a Native block. ch-go's client encodes with WriteBlock
// or, when compressing, with EncodeBlock; both must give the same bytes.
func encode(tb testing.TB, b Block) []byte {
	tb.Helper()
	in := b.Input()
	var buf proto.Buffer
	require.NoError(tb, proto.Block{Columns: len(in), Rows: b.Rows()}.EncodeRawBlock(&buf, 0, in))

	var written bytes.Buffer
	w := proto.NewWriter(&written, new(proto.Buffer))
	require.NoError(tb, proto.Block{Columns: len(in), Rows: b.Rows()}.WriteBlock(w, 0, in))
	_, err := w.Flush()
	require.NoError(tb, err)
	require.Equal(tb, buf.Buf, written.Bytes(), "EncodeBlock and WriteBlock differ")
	return buf.Buf
}

// assertColumns checks the columns of in against the exporter's INSERT column
// list, in order, and their types against its CREATE TABLE statement.
func assertColumns(t *testing.T, in proto.Input, insertSQL, ddl string) {
	t.Helper()
	list := insertSQL[strings.Index(insertSQL, "(")+1 : strings.Index(insertSQL, ")")]
	var names []string
	for _, c := range in {
		names = append(names, c.Name)
	}
	assert.Equal(t, strings.Fields(strings.ReplaceAll(list, ",", " ")), names, "INSERT column list")

	norm := func(s string) string {
		return strings.Join(strings.Fields(strings.NewReplacer("`", "", ",", " , ").Replace(s)), " ")
	}
	ddl = norm(ddl)
	for _, c := range in {
		name, typ := c.Name, string(c.Data.Type())
		if group, sub, ok := strings.Cut(name, "."); ok { // subcolumn of Nested(...)
			require.Contains(t, ddl, " "+group+" Nested (")
			name, typ = sub, strings.TrimSuffix(strings.TrimPrefix(typ, "Array("), ")")
		}
		assert.Contains(t, ddl, " "+name+" "+norm(typ)+" ", "DDL type of %s", c.Name)
	}
}

func TestLogsColumns(t *testing.T) {
	var insert, ddl bytes.Buffer
	require.NoError(t, sqltemplates.LogsInsertTmpl.Execute(&insert, sqltemplates.InsertData{
		Database: "db", TableName: "logs", FeatureColumnNames: ", EventName", FeatureColumnPositions: ", ?",
	}))
	require.NoError(t, sqltemplates.LogsCreateTableTmpl.Execute(&ddl, sqltemplates.CreateTableData{
		Database: "db", TableName: "logs", Engine: "MergeTree()",
	}))
	in := NewLogsBlock(LogsFeatures{EventName: true}).Input()
	assertColumns(t, in, insert.String(), ddl.String())
	assert.Equal(t, in[:len(in)-1].Columns(), NewLogsBlock(LogsFeatures{}).Input().Columns())
}

func TestTracesColumns(t *testing.T) {
	insert := fmt.Sprintf(sqltemplates.TracesInsert, "db", "traces", ", ScopeAttributes", ", ?")
	var ddl strings.Builder
	require.NoError(t, sqltemplates.TracesCreateTableTmpl.Execute(&ddl, sqltemplates.CreateTableData{
		Database: "db", TableName: "traces", Engine: "MergeTree()",
	}))
	in := NewTracesBlock(TracesFeatures{ScopeAttributes: true}).Input()
	assertColumns(t, in, insert, ddl.String())
	assert.Equal(t, in[:len(in)-1].Columns(), NewTracesBlock(TracesFeatures{}).Input().Columns())
}
