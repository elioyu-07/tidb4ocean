// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package executor_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	parquetformat "github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/external"
	externalparquet "github.com/pingcap/tidb/pkg/external/parquet"
	"github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func writeFieldIDParquet(t *testing.T, fields []arrow.Field, columns [][]int64) []byte {
	t.Helper()
	mem := memory.DefaultAllocator
	schema := arrow.NewSchema(fields, nil)
	arrays := make([]arrow.Array, len(columns))
	for i, values := range columns {
		builder := array.NewInt64Builder(mem)
		builder.AppendValues(values, nil)
		arrays[i] = builder.NewInt64Array()
		builder.Release()
		defer arrays[i].Release()
	}
	record := array.NewRecord(schema, arrays, int64(len(columns[0])))
	defer record.Release()
	var object bytes.Buffer
	writer, err := pqarrow.NewFileWriter(schema, &object, parquetformat.NewWriterProperties(), pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())
	return object.Bytes()
}

func fieldIDColumn(name, id string) arrow.Field {
	return arrow.Field{Name: name, Type: arrow.PrimitiveTypes.Int64, Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{id})}
}

// TestExternalFieldIDEvolutionSQLAndHybrid is the checked-in SQL/Hybrid
// counterpart to the decoder-only field-ID tests. It decodes two files with
// different physical layouts, then drives the resulting rows through the
// ordinary external-table SQL path and a native/external join.
func TestExternalFieldIDEvolutionSQLAndHybrid(t *testing.T) {
	previous := external.LakeCapabilityEnabled()
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(previous) })

	fieldsReordered := []arrow.Field{fieldIDColumn("v", "2"), fieldIDColumn("id", "1")}
	fieldsCanonical := []arrow.Field{fieldIDColumn("id", "1"), fieldIDColumn("v", "2")}
	objects := map[string][]byte{
		"reordered.parquet": writeFieldIDParquet(t, fieldsReordered, [][]int64{{222, 444}, {2, 4}}),
		"canonical.parquet": writeFieldIDParquet(t, fieldsCanonical, [][]int64{{1, 3}, {111, 333}}),
	}
	store := fieldIDObjectStore{objects: objects}
	rows := make([][]types.Datum, 0, 4)
	for _, key := range []string{"reordered.parquet", "canonical.parquet"} {
		footer, err := externalparquet.ReadFooter(context.Background(), store, key, 0)
		require.NoError(t, err)
		batches, err := (externalparquet.ArrowDecoder{Store: store, BatchSize: 64}).DecodeWithFieldIDs(
			context.Background(), key, footer, []int{0, 1}, nil, 0, []int{1, 2},
		)
		require.NoError(t, err)
		for _, batch := range batches {
			rows = append(rows, batch.Rows...)
		}
	}

	storeHandle := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, storeHandle)
	require.NoError(t, external.RegisterCatalogProfile(external.CatalogProfile{Name: "field-id-sql-catalog"}))
	require.NoError(t, external.RegisterCredentialProfile(external.CredentialProfile{Name: "field-id-sql-credential", Secret: "test-only"}))
	tk.MustExec("USE test")
	tk.MustExec("CREATE EXTERNAL TABLE evolved (id BIGINT, v BIGINT) WITH (connector='mock', catalog_profile='field-id-sql-catalog', namespace='analytics', table='evolved', credential_profile='field-id-sql-credential')")
	tableInfo, err := domain.GetDomain(tk.Session()).InfoSchema().TableByName(context.Background(), model.NewCIStr("test"), model.NewCIStr("evolved"))
	require.NoError(t, err)
	external.RegisterProvider(tableInfo.Meta().ID, external.MockProvider{Batches: []external.ExternalBatch{{Rows: rows}}})
	t.Cleanup(func() { external.UnregisterProvider(tableInfo.Meta().ID) })

	tk.MustQuery("SELECT id, v FROM evolved ORDER BY id").Check(testkit.Rows("1 111", "2 222", "3 333", "4 444"))
	tk.MustQuery("SELECT id, v FROM evolved WHERE id >= 2 ORDER BY id").Check(testkit.Rows("2 222", "3 333", "4 444"))
	tk.MustExec("CREATE TABLE dim (id BIGINT PRIMARY KEY, weight BIGINT)")
	tk.MustExec("INSERT INTO dim VALUES (2, 20), (4, 40), (9, 90)")
	tk.MustQuery("SELECT e.id, d.weight FROM evolved e JOIN dim d ON e.id=d.id ORDER BY e.id").Check(testkit.Rows("2 20", "4 40"))
}

type fieldIDObjectStore struct{ objects map[string][]byte }

func (s fieldIDObjectStore) Size(_ context.Context, key string) (int64, error) {
	return int64(len(s.objects[key])), nil
}

func (s fieldIDObjectStore) ReadRange(_ context.Context, key string, offset, length int64) ([]byte, error) {
	data := s.objects[key]
	return data[offset : offset+length], nil
}

var _ externalparquet.ObjectStore = fieldIDObjectStore{}
