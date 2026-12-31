// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package executor_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/external"
	externalscan "github.com/pingcap/tidb/pkg/external/scan"
	metamodel "github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/require"
)

type cancelProvider struct{ reader *cancelReader }

func (p cancelProvider) NewReader(context.Context, *metamodel.TableInfo) (external.BatchReader, error) {
	return p.reader, nil
}

type cancelReader struct {
	started chan struct{}
	closed  atomic.Bool
}

type columnarCancelProvider struct{ reader *columnarCancelReader }

func (p columnarCancelProvider) NewReader(context.Context, *metamodel.TableInfo) (external.BatchReader, error) {
	return p.reader, nil
}

type columnarCancelReader struct {
	started         chan struct{}
	secondRequested chan struct{}
	closed          atomic.Bool
	first           atomic.Bool
}

func (r *columnarCancelReader) Open(context.Context) error {
	close(r.started)
	return nil
}

func (r *columnarCancelReader) Next(ctx context.Context) (external.ExternalBatch, error) {
	if r.first.CompareAndSwap(false, true) {
		return external.ExternalBatch{Columnar: &external.ColumnarBatch{
			RowCount: 1,
			Columns:  [][]types.Datum{{types.NewIntDatum(1)}, {types.NewStringDatum("payload")}},
		}}, nil
	}
	close(r.secondRequested)
	<-ctx.Done()
	return external.ExternalBatch{}, ctx.Err()
}

func (r *columnarCancelReader) Close() error {
	r.closed.Store(true)
	return nil
}

type failureProvider struct{ reader *failureReader }

func (p failureProvider) NewReader(context.Context, *metamodel.TableInfo) (external.BatchReader, error) {
	return p.reader, nil
}

type failureReader struct{ calls int }

func (r *failureReader) Open(context.Context) error { return nil }
func (r *failureReader) Next(context.Context) (external.ExternalBatch, error) {
	if r.calls == 0 {
		r.calls++
		return external.ExternalBatch{Rows: [][]types.Datum{{types.NewIntDatum(1)}}}, nil
	}
	return external.ExternalBatch{}, errors.New("external source failed")
}
func (r *failureReader) Close() error { return nil }

func (r *cancelReader) Open(context.Context) error {
	close(r.started)
	return nil
}

func (r *cancelReader) Next(ctx context.Context) (external.ExternalBatch, error) {
	<-ctx.Done()
	return external.ExternalBatch{}, ctx.Err()
}

func (r *cancelReader) Close() error {
	r.closed.Store(true)
	return nil
}

func TestMockExternalTableEndToEnd(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	require.NoError(t, external.RegisterCatalogProfile(external.CatalogProfile{Name: "catalog-test"}))
	require.NoError(t, external.RegisterCredentialProfile(external.CredentialProfile{Name: "credential-test", Secret: "secret"}))
	tk.MustExec("use test")
	identity := external.ExternalIdentity{Connector: "mock", CatalogProfile: "catalog-test", Namespace: "analytics", Table: "catalog_orders", CredentialProfile: "credential-test"}
	external.RegisterIdentityProvider(identity, external.MockProvider{SchemaColumns: []*metamodel.ColumnInfo{{
		Name: model.NewCIStr("id"), Offset: 0, State: metamodel.StatePublic,
		FieldType: *types.NewFieldType(mysql.TypeLonglong),
	}, {Name: model.NewCIStr("amount"), Offset: 1, State: metamodel.StatePublic,
		FieldType: *types.NewFieldType(mysql.TypeLonglong),
	}}})
	tk.MustExec("CREATE EXTERNAL TABLE catalog_orders WITH (connector='mock', catalog_profile='catalog-test', namespace='analytics', table='catalog_orders', credential_profile='credential-test')")
	warnings := tk.MustQuery("SHOW WARNINGS").Rows()
	require.NotEmpty(t, warnings)
	require.Contains(t, warnings[0][2], "CREATE EXTERNAL TABLE is transitional")
	catalogInfo, err := domain.GetDomain(tk.Session()).InfoSchema().TableByName(context.Background(), model.NewCIStr("test"), model.NewCIStr("catalog_orders"))
	require.NoError(t, err)
	require.Len(t, catalogInfo.Meta().Columns, 2)
	tk.MustExec("CREATE EXTERNAL TABLE orders (id INT, amount INT) WITH (connector='mock', catalog_profile='catalog-test', namespace='analytics', table='orders', credential_profile='credential-test')")

	tableInfo, err := domain.GetDomain(tk.Session()).InfoSchema().TableByName(
		context.Background(), model.NewCIStr("test"), model.NewCIStr("orders"),
	)
	require.NoError(t, err)
	require.True(t, tableInfo.Meta().IsExternal)
	require.Equal(t, "mock", tableInfo.Meta().ExternalConnector)
	require.Equal(t, "catalog-test", tableInfo.Meta().ExternalCatalogProfile)
	require.Equal(t, "credential-test", tableInfo.Meta().ExternalCredentialProfile)
	showCreate := tk.MustQuery("SHOW CREATE TABLE orders").Rows()
	require.Contains(t, showCreate[0][1], "CREATE EXTERNAL TABLE")
	require.Contains(t, showCreate[0][1], "catalog_profile='catalog-test'")
	external.RegisterProvider(tableInfo.Meta().ID, external.MockProvider{
		Batches: []external.ExternalBatch{{
			Rows: [][]types.Datum{
				{types.NewIntDatum(1), types.NewIntDatum(10)},
				{types.NewIntDatum(2), types.NewIntDatum(20)},
			},
		}},
		PushedDown: "projection",
		Residual:   "filter,limit,aggregate",
		Metrics: external.ScanMetrics{
			SelectedPages: 2, PrunedPages: 3, RetainedUncertainPages: 1,
			RemoteRequests: 4, RemoteBytes: 4096, Prefetches: 1,
			CacheHits: 5, CacheMisses: 2, CacheEvictions: 1,
			MetadataWorkers: 2, MetadataThreshold: 8,
		},
	})
	t.Cleanup(func() { external.UnregisterProvider(tableInfo.Meta().ID) })

	tk.MustQuery("SELECT id, amount FROM orders ORDER BY id").Check(testkit.Rows("1 10", "2 20"))
	tk.MustQuery("SELECT id FROM orders ORDER BY id").Check(testkit.Rows("1", "2"))
	tk.MustQuery("SELECT amount FROM orders WHERE id = 2").Check(testkit.Rows("20"))
	tk.MustQuery("SELECT id, amount FROM orders WHERE id = 2").Check(testkit.Rows("2 20"))
	tk.MustQuery("SELECT id + 1 FROM orders ORDER BY id").Check(testkit.Rows("2", "3"))
	tk.MustQuery("SELECT id FROM orders").Check(testkit.Rows("1", "2"))
	for _, sql := range []string{
		"INSERT INTO orders VALUES (3, 30)",
		"UPDATE orders SET amount=30 WHERE id=1",
		"DELETE FROM orders WHERE id=1",
	} {
		require.ErrorIs(t, tk.ExecToErr(sql), external.ErrExternalTableReadOnly)
	}
	metrics, ok := external.LastScanMetrics(tableInfo.Meta().ID)
	require.True(t, ok)
	require.Equal(t, int64(2), metrics.Rows)
	require.Greater(t, metrics.Bytes, int64(0))
	require.Equal(t, "projection", metrics.PushedDown)
	require.Equal(t, "filter,limit,aggregate", metrics.Residual)
	// Runtime scan diagnostics are exposed through INFORMATION_SCHEMA so an
	// operator can inspect the last completed external scan without reaching
	// into process-local Go state.
	metricRows := tk.MustQuery("SELECT table_id, snapshot_id, selected_files, pruned_files, read_files, `rows`, bytes, pushed_down, residual FROM information_schema.tidb_external_scan_metrics WHERE table_id = " + fmt.Sprint(tableInfo.Meta().ID)).Rows()
	require.Len(t, metricRows, 1)
	require.Equal(t, fmt.Sprint(tableInfo.Meta().ID), metricRows[0][0])
	require.Equal(t, "2", metricRows[0][5])
	require.Equal(t, "projection", metricRows[0][7])
	require.Equal(t, "filter,limit,aggregate", metricRows[0][8])
	pageMetrics := tk.MustQuery("SELECT selected_pages, pruned_pages, retained_uncertain_pages, remote_requests, remote_bytes, prefetches, cache_hits, cache_misses, cache_evictions, metadata_workers, metadata_threshold FROM information_schema.tidb_external_scan_metrics WHERE table_id = " + fmt.Sprint(tableInfo.Meta().ID)).Rows()
	require.Len(t, pageMetrics, 1)
	require.Equal(t, []any{"2", "3", "1", "4", "4096", "1", "5", "2", "1", "2", "8"}, pageMetrics[0])
	external.SetScanDiagnostic(tableInfo.Meta().ID, external.ScanDiagnostic{
		SourceIdentity: externalscan.SourceIdentity{CatalogUUID: "catalog-uuid", Namespace: []string{"analytics"}, Table: "orders"},
		SnapshotID:     "snapshot-101", SplitCount: 2, ReadFiles: 2, Concurrency: 2, Retries: 1,
		FinalState: externalscan.StateSucceeded,
	})
	diagnosticRows := tk.MustQuery("SELECT source_catalog_uuid, source_namespace, source_table, pinned_snapshot, split_count, read_files, concurrency, retries, final_state FROM information_schema.tidb_external_scan_metrics WHERE table_id = " + fmt.Sprint(tableInfo.Meta().ID)).Rows()
	require.Len(t, diagnosticRows, 1)
	require.Equal(t, "catalog-uuid", diagnosticRows[0][0])
	require.Equal(t, "analytics", diagnosticRows[0][1])
	require.Equal(t, "orders", diagnosticRows[0][2])
	require.Equal(t, "snapshot-101", diagnosticRows[0][3])
	require.Equal(t, "2", diagnosticRows[0][4])
	require.Equal(t, "0", diagnosticRows[0][5])
	require.Equal(t, "2", diagnosticRows[0][6])
	require.Equal(t, "1", diagnosticRows[0][7])
	require.Equal(t, "succeeded", diagnosticRows[0][8])
	externalExplain := tk.MustQuery("EXPLAIN SELECT id FROM orders").Rows()
	// External scans execute in TiDB, not in a TiKV coprocessor task.
	externalExplainRow := externalExplain[len(externalExplain)-1]
	require.Equal(t, "root", externalExplainRow[2])
	require.Contains(t, externalExplainRow[4], "external source:connector=mock")
	require.Contains(t, externalExplainRow[4], "catalog=catalog-test")
	require.Contains(t, externalExplainRow[4], "pushed-down:projection")
	require.Contains(t, externalExplainRow[4], "residual:filter,limit,aggregate")
	analyzed := tk.MustQuery("EXPLAIN ANALYZE SELECT id FROM orders LIMIT 10").Rows()
	require.Len(t, analyzed, 3)
	// Runtime rows must be reported on both the TableReader and its external
	// TableFullScan source; a zero source count hides real scan work.
	require.Equal(t, "2", analyzed[1][2])
	require.Equal(t, "2", analyzed[2][2])
	require.Equal(t, "root", analyzed[2][3])
	require.Contains(t, analyzed[2][5], "external_task:{")
	require.Contains(t, analyzed[2][5], "rows:2")
	tk.MustQuery("SELECT COUNT(*) FROM orders").Check(testkit.Rows("2"))
	// The source offset for amount is 1, but the pruned child schema for these
	// queries contains only amount at chunk index 0. Keep this regression here
	// so projection pruning cannot silently read id instead of amount.
	tk.MustQuery("SELECT amount FROM orders ORDER BY amount").Check(testkit.Rows("10", "20"))
	tk.MustQuery("SELECT SUM(amount) FROM orders").Check(testkit.Rows("30"))
	tk.MustQuery("SELECT amount FROM orders WHERE amount = 20").Check(testkit.Rows("20"))
	explain := tk.MustQuery("EXPLAIN SELECT COUNT(*) FROM orders").Rows()
	require.Equal(t, "root", explain[0][2])
	tk.MustQuery("SELECT id FROM orders LIMIT 1").Check(testkit.Rows("1"))
	tk.MustQuery("SELECT id FROM orders ORDER BY id LIMIT 1").Check(testkit.Rows("1"))
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	rs, err := tk.ExecWithContext(canceledCtx, "SELECT id FROM orders")
	if err == nil {
		_, err = sqlexec.DrainRecordSet(canceledCtx, rs, 1024)
		_ = rs.Close()
	}
	require.ErrorIs(t, err, context.Canceled)
	// Turning the optional Lake Capability off does not alter a representative
	// Native Table query.
	tk.MustExec("CREATE TABLE native_orders (id INT PRIMARY KEY, amount INT)")
	tk.MustExec("INSERT INTO native_orders VALUES (1, 100), (2, 200), (3, 300)")
	external.SetLakeCapabilityEnabled(false)
	tk.MustQuery("SELECT id, amount FROM native_orders ORDER BY id").Check(testkit.Rows("1 100", "2 200", "3 300"))
	external.SetLakeCapabilityEnabled(true)
	tk.MustQuery("SELECT n.id, o.amount FROM native_orders n INNER JOIN orders o ON n.id = o.id ORDER BY n.id").Check(testkit.Rows("1 10", "2 20"))
	external.SetLakeCapabilityEnabled(false)
	require.ErrorContains(t, tk.ExecToErr("SELECT id FROM orders"), "lake capability is disabled")
	external.SetLakeCapabilityEnabled(true)
	external.UnregisterProvider(tableInfo.Meta().ID)
	require.ErrorContains(t, tk.ExecToErr("SELECT id FROM orders"), "external table provider is not registered")
}

func TestLegacyIcebergExternalTableRejected(t *testing.T) {
	previous := external.LakeCapabilityEnabled()
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(previous) })
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	tk.MustExec("USE test")
	err := tk.ExecToErr("CREATE EXTERNAL TABLE legacy_orders (id INT) WITH (connector='iceberg', catalog_profile='prod', namespace='analytics', table='orders', credential_profile='lake')")
	require.ErrorIs(t, err, external.ErrLegacyExternalTable)
	_, err = tk.Exec("SHOW TABLES LIKE 'legacy_orders'")
	require.NoError(t, err)
	require.Empty(t, tk.MustQuery("SHOW TABLES LIKE 'legacy_orders'").Rows())
}

func TestLakeCapabilityNativeTopNWithoutExternalInput(t *testing.T) {
	previous := external.LakeCapabilityEnabled()
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(previous) })

	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("lake=%t", enabled), func(t *testing.T) {
			external.SetLakeCapabilityEnabled(enabled)
			tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
			tk.MustExec("use test")
			tk.MustExec("create table src (id int primary key, k int not null)")
			tk.MustExec("create table dst (id int)")
			tk.MustExec("insert into src values (1,10),(2,20)")

			// The expression injects a Projection below TopN. It is still a
			// native row source, even when the Lake capability is enabled.
			const top = "select id from src order by k+1 desc limit 1"
			tk.MustQuery(top).Check(testkit.Rows("2"))
			tk.MustQuery(top + " offset 1").Check(testkit.Rows("1"))
			tk.MustQuery("select id from src order by k+1 desc limit 1000001").Check(testkit.Rows("2", "1"))
			tk.MustExec("prepare stmt from '" + top + "'")
			tk.MustQuery("execute stmt").Check(testkit.Rows("2"))
			tk.MustQuery("execute stmt").Check(testkit.Rows("2"))
			tk.MustExec("deallocate prepare stmt")

			tk.MustExec("insert into dst " + top)
			require.Equal(t, uint64(1), tk.Session().AffectedRows())
			tk.MustQuery("select id from dst").Check(testkit.Rows("2"))
			tk.MustExec("update src set k=k+100 order by k+1 desc limit 1")
			require.Equal(t, uint64(1), tk.Session().AffectedRows())
			tk.MustQuery("select id,k from src order by id").Check(testkit.Rows("1 10", "2 120"))
			tk.MustExec("delete from src order by k+1 desc limit 1")
			require.Equal(t, uint64(1), tk.Session().AffectedRows())
			tk.MustQuery("select id from src").Check(testkit.Rows("1"))
		})
	}
}

func TestColumnarLengthGroupedAggregation(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	require.NoError(t, external.RegisterCatalogProfile(external.CatalogProfile{Name: "catalog-columnar-length"}))
	require.NoError(t, external.RegisterCredentialProfile(external.CredentialProfile{Name: "credential-columnar-length", Secret: "secret"}))
	tk.MustExec("use test")
	tk.MustExec("CREATE EXTERNAL TABLE columnar_length_orders (id INT NOT NULL, payload VARCHAR(32)) WITH (connector='mock', catalog_profile='catalog-columnar-length', namespace='analytics', table='columnar_length_orders', credential_profile='credential-columnar-length')")
	tableInfo, err := domain.GetDomain(tk.Session()).InfoSchema().TableByName(
		context.Background(), model.NewCIStr("test"), model.NewCIStr("columnar_length_orders"),
	)
	require.NoError(t, err)
	external.RegisterProvider(tableInfo.Meta().ID, external.MockProvider{Batches: []external.ExternalBatch{{Columnar: &external.ColumnarBatch{
		RowCount: 4,
		Columns: [][]types.Datum{{types.NewIntDatum(1), types.NewIntDatum(2), types.NewIntDatum(3), types.NewIntDatum(4)}, {
			types.NewStringDatum("a"), types.NewStringDatum("bb"), types.NewDatum(nil), types.NewStringDatum("dddd"),
		}},
	}}}})
	t.Cleanup(func() { external.UnregisterProvider(tableInfo.Meta().ID) })
	tk.MustQuery("SELECT id % 2 AS grp, COUNT(*) AS cnt, SUM(LENGTH(payload)) AS bytes FROM columnar_length_orders GROUP BY id % 2 ORDER BY grp").Check(testkit.Rows("0 2 6", "1 2 1"))
	tk.MustQuery("SELECT id, payload FROM columnar_length_orders ORDER BY id DESC LIMIT 2").Check(testkit.Rows("4 dddd", "3 <nil>"))
	// An expression unsupported by the columnar bridge needs ordinary projection.
	tk.MustQuery("SELECT id FROM columnar_length_orders ORDER BY id+1 DESC LIMIT 2").Check(testkit.Rows("4", "3"))
}

func TestColumnarMixedJoinGroupByLimitCorrectness(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	require.NoError(t, external.RegisterCatalogProfile(external.CatalogProfile{Name: "catalog-columnar-join"}))
	require.NoError(t, external.RegisterCredentialProfile(external.CredentialProfile{Name: "credential-columnar-join", Secret: "secret"}))
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE columnar_join_dim (id INT PRIMARY KEY, grp INT)")
	tk.MustExec("INSERT INTO columnar_join_dim VALUES (1, 10), (2, 10), (3, 20), (4, 20)")
	tk.MustExec("CREATE EXTERNAL TABLE columnar_join_orders (id INT, payload VARCHAR(32)) WITH (connector='mock', catalog_profile='catalog-columnar-join', namespace='analytics', table='columnar_join_orders', credential_profile='credential-columnar-join')")
	tableInfo, err := domain.GetDomain(tk.Session()).InfoSchema().TableByName(
		context.Background(), model.NewCIStr("test"), model.NewCIStr("columnar_join_orders"),
	)
	require.NoError(t, err)
	external.RegisterProvider(tableInfo.Meta().ID, external.MockProvider{Batches: []external.ExternalBatch{{Columnar: &external.ColumnarBatch{
		RowCount: 4,
		Columns: [][]types.Datum{{types.NewIntDatum(1), types.NewIntDatum(2), types.NewIntDatum(3), types.NewIntDatum(4)}, {
			types.NewStringDatum("a"), types.NewStringDatum("bb"), types.NewDatum(nil), types.NewStringDatum("dddd"),
		}},
	}}}})
	t.Cleanup(func() { external.UnregisterProvider(tableInfo.Meta().ID) })
	tk.MustQuery("SELECT d.grp, COUNT(*) AS cnt, SUM(LENGTH(o.payload)) AS bytes FROM columnar_join_dim d JOIN columnar_join_orders o ON d.id = o.id GROUP BY d.grp ORDER BY d.grp LIMIT 2").Check(testkit.Rows("10 2 3", "20 2 4"))
	// CHAR_LENGTH is intentionally outside the narrow columnar bridge; the
	// executor must materialize rows and retain exact NULL/fallback semantics.
	tk.MustQuery("SELECT d.grp, COUNT(*) AS cnt, SUM(CHAR_LENGTH(o.payload)) AS chars FROM columnar_join_dim d JOIN columnar_join_orders o ON d.id = o.id GROUP BY d.grp ORDER BY d.grp LIMIT 2").Check(testkit.Rows("10 2 3", "20 2 4"))
	// ASCII is another unsupported expression and must use the row fallback
	// rather than silently dropping the external rows.
	tk.MustQuery("SELECT d.grp, SUM(ASCII(o.payload)) AS ascii_sum FROM columnar_join_dim d JOIN columnar_join_orders o ON d.id = o.id GROUP BY d.grp ORDER BY d.grp LIMIT 2").Check(testkit.Rows("10 195", "20 100"))
}

func TestExternalTableReaderCancellationClosesReader(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	require.NoError(t, external.RegisterCatalogProfile(external.CatalogProfile{Name: "catalog-cancel"}))
	require.NoError(t, external.RegisterCredentialProfile(external.CredentialProfile{Name: "credential-cancel", Secret: "secret"}))
	tk.MustExec("use test")
	tk.MustExec("CREATE EXTERNAL TABLE cancel_orders (id INT) WITH (connector='mock', catalog_profile='catalog-cancel', namespace='analytics', table='cancel_orders', credential_profile='credential-cancel')")
	tableInfo, err := domain.GetDomain(tk.Session()).InfoSchema().TableByName(
		context.Background(), model.NewCIStr("test"), model.NewCIStr("cancel_orders"),
	)
	require.NoError(t, err)
	reader := &cancelReader{started: make(chan struct{})}
	external.RegisterProvider(tableInfo.Meta().ID, cancelProvider{reader: reader})
	t.Cleanup(func() { external.UnregisterProvider(tableInfo.Meta().ID) })

	rs, err := tk.Exec("SELECT id FROM cancel_orders")
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		errCh <- rs.Next(ctx, rs.NewChunk(nil))
	}()
	select {
	case <-reader.started:
	case <-time.After(time.Second):
		t.Fatal("external reader did not open")
	}
	cancel()
	require.ErrorIs(t, <-errCh, context.Canceled)
	require.True(t, reader.closed.Load())
	require.NoError(t, rs.Close())
}

func TestColumnarGroupedAggregationCancellationClosesReader(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	require.NoError(t, external.RegisterCatalogProfile(external.CatalogProfile{Name: "catalog-columnar-cancel"}))
	require.NoError(t, external.RegisterCredentialProfile(external.CredentialProfile{Name: "credential-columnar-cancel", Secret: "secret"}))
	tk.MustExec("use test")
	tk.MustExec("CREATE EXTERNAL TABLE columnar_cancel_orders (id INT, payload VARCHAR(32)) WITH (connector='mock', catalog_profile='catalog-columnar-cancel', namespace='analytics', table='columnar_cancel_orders', credential_profile='credential-columnar-cancel')")
	tableInfo, err := domain.GetDomain(tk.Session()).InfoSchema().TableByName(
		context.Background(), model.NewCIStr("test"), model.NewCIStr("columnar_cancel_orders"),
	)
	require.NoError(t, err)
	reader := &columnarCancelReader{started: make(chan struct{}), secondRequested: make(chan struct{})}
	external.RegisterProvider(tableInfo.Meta().ID, columnarCancelProvider{reader: reader})
	t.Cleanup(func() { external.UnregisterProvider(tableInfo.Meta().ID) })

	rs, err := tk.Exec("SELECT id % 2 AS grp, COUNT(*) AS cnt, SUM(LENGTH(payload)) AS bytes FROM columnar_cancel_orders GROUP BY id % 2")
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		errCh <- rs.Next(ctx, rs.NewChunk(nil))
	}()
	select {
	case <-reader.started:
	case <-time.After(time.Second):
		t.Fatal("columnar external reader did not open")
	}
	select {
	case <-reader.secondRequested:
	case <-time.After(time.Second):
		t.Fatal("columnar aggregation did not request the next batch")
	}
	cancel()
	require.ErrorIs(t, <-errCh, context.Canceled)
	require.True(t, reader.closed.Load())
	require.NoError(t, rs.Close())
}

func TestExternalTableReaderFailureIsNotSilent(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(false) })
	require.NoError(t, external.RegisterCatalogProfile(external.CatalogProfile{Name: "catalog-failure"}))
	require.NoError(t, external.RegisterCredentialProfile(external.CredentialProfile{Name: "credential-failure", Secret: "secret"}))
	tk.MustExec("use test")
	tk.MustExec("CREATE EXTERNAL TABLE failure_orders (id INT) WITH (connector='mock', catalog_profile='catalog-failure', namespace='analytics', table='failure_orders', credential_profile='credential-failure')")
	tableInfo, err := domain.GetDomain(tk.Session()).InfoSchema().TableByName(
		context.Background(), model.NewCIStr("test"), model.NewCIStr("failure_orders"),
	)
	require.NoError(t, err)
	external.RegisterProvider(tableInfo.Meta().ID, failureProvider{reader: &failureReader{}})
	t.Cleanup(func() { external.UnregisterProvider(tableInfo.Meta().ID) })

	rs, err := tk.Exec("SELECT id FROM failure_orders")
	require.NoError(t, err)
	ctx := context.Background()
	req := rs.NewChunk(nil)
	require.EqualError(t, rs.Next(ctx, req), "external source failed")
	// A post-delivery reader failure must fail the statement closed rather than
	// returning a partial chunk as a successful result.
	require.Zero(t, req.NumRows())
	require.NoError(t, rs.Close())
	metrics, ok := external.LastScanMetrics(tableInfo.Meta().ID)
	require.True(t, ok)
	require.Zero(t, metrics.Rows)
	require.Zero(t, metrics.Bytes)
}

// catalogScanFixture accepts filters for pruning, not for exact row
// selection. Any accepted limit truncates the source before TiDB sees it.
type catalogScanFixture struct {
	external.MockProvider
	view        external.MaterializedExternalTable
	resolveErr  error
	resolutions int
	// Each snapshot exposes a different number of rows, with ids 1..N.
	rowsBySnapshot map[int64]int64
}

func (p *catalogScanFixture) ResolveAndMaterializeCatalogTable(context.Context, external.CatalogTableReference) (external.MaterializedExternalTable, error) {
	p.resolutions++
	return p.view, p.resolveErr
}

func (*catalogScanFixture) Capabilities(context.Context, external.ExternalObjectContext) (external.CapabilitySet, error) {
	return external.CapabilitySet{Bits: external.CapabilityFilter | external.CapabilityLimit | external.CapabilityJoinKeyCollection}, nil
}

func (p *catalogScanFixture) NewReaderWithPushdown(ctx context.Context, obj external.ExternalObjectContext, request external.NegotiatedPushdown) (external.BatchReader, error) {
	rows := make([][]types.Datum, 0, 100)
	for i := int64(1); i <= p.rowsBySnapshot[obj.SnapshotID]; i++ {
		if request.JoinKeySetAccepted && !slices.Contains(request.JoinKeySet.Values, i) {
			continue
		}
		if request.LimitAccepted && i > request.AcceptedLimit {
			break
		}
		rows = append(rows, types.MakeDatums(i))
	}
	return external.MockProvider{Batches: []external.ExternalBatch{{Rows: rows}}}.NewReader(ctx, p.view.TableInfo)
}

func setupCatalogScan(t *testing.T) (*testkit.TestKit, *testkit.TestKit, *catalogScanFixture) {
	t.Helper()
	previous := external.LakeCapabilityEnabled()
	external.SetLakeCapabilityEnabled(true)
	t.Cleanup(func() { external.SetLakeCapabilityEnabled(previous) })
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	catalog, err := external.NewExternalCatalogDescriptor("lake", "limit-1", "limit-test", "cred-limit")
	require.NoError(t, err)
	id, err := external.NewCatalogIdentity(catalog.UUID, []string{"analytics"}, "src")
	require.NoError(t, err)
	view, err := external.MaterializeExternalTable(external.ResolvedExternalTable{
		Catalog: catalog, Identity: id, LogicalDatabase: id.NamespaceKey(), VirtualObjectID: id.VirtualObjectID(),
	}, external.ExternalObjectContextInput{
		SchemaID: 1, SchemaFingerprint: "v1", SchemaColumns: []string{"id"},
		MetadataLocation: "metadata.json", SnapshotID: 1, ManifestList: "manifest.avro",
	}, []*metamodel.ColumnInfo{{ID: 1, Name: model.NewCIStr("id"), State: metamodel.StatePublic, FieldType: *types.NewFieldType(mysql.TypeLonglong)}})
	require.NoError(t, err)
	// The test stats handle requires a real schema ID even for virtual tables.
	db, ok := domain.GetDomain(tk.Session()).InfoSchema().SchemaByName(model.NewCIStr("test"))
	require.True(t, ok)
	view.TableInfo.DBID = db.ID
	provider := &catalogScanFixture{view: view, rowsBySnapshot: map[int64]int64{1: 100}}
	auth := external.NewMemoryCatalogAuthorizer()
	auth.GrantUsage("reader", catalog)
	auth.GrantSelect("reader", id)
	external.SetCatalogAuthorizationBinding(tk.Session(), external.CatalogAuthorizationBinding{
		Principal:  func() string { return "reader" },
		Authorizer: func() external.CatalogAuthorizer { return auth },
	})
	tk.Session().SetValue(external.CatalogReferenceMaterializerKey{}, provider)
	external.RegisterProvider(view.TableInfo.ID, provider)
	t.Cleanup(func() { external.UnregisterProvider(view.TableInfo.ID) })

	return tk, testkit.NewTestKit(t, store), provider
}

func TestExternalLimitAfterResidual(t *testing.T) {
	tk, verifier, _ := setupCatalogScan(t)
	tk.MustExec("create table dst(id bigint)")
	const scan = "select id from lake.analytics.src"
	const match = scan + " where id=99"
	tk.MustQuery(match).Check(testkit.Rows("99"))
	got := tk.MustQuery(match + " limit 1")
	tk.MustExec("insert into dst " + match + " limit 1")
	affected := tk.Session().AffectedRows()
	tk.MustQuery("show warnings").Check(testkit.Rows())
	stored := verifier.MustQuery("select id from test.dst")
	t.Run("read", func(t *testing.T) {
		require.Equal(t, testkit.Rows("99"), got.Rows())
	})
	t.Run("write", func(t *testing.T) {
		require.Equal(t, uint64(1), affected)
		require.Equal(t, testkit.Rows("99"), stored.Rows())
	})
	tk.MustQuery(scan + " where id>=99 limit 1 offset 1").Check(testkit.Rows("100"))
	tk.MustQuery(scan + " where id=101 limit 1").Check(testkit.Rows())
}

func TestCatalogDiscoveryStatements(t *testing.T) {
	tk, _, _ := setupCatalogScan(t)
	t.Run("describe", func(t *testing.T) {
		require.NotEmpty(t, tk.MustQuery("DESCRIBE lake.analytics.src").Rows())
	})
	t.Run("show columns", func(t *testing.T) {
		require.NotEmpty(t, tk.MustQuery("SHOW COLUMNS FROM lake.analytics.src").Rows())
	})
	t.Run("show create", func(t *testing.T) {
		require.NotEmpty(t, tk.MustQuery("SHOW CREATE TABLE lake.analytics.src").Rows())
	})
}

func TestRefreshExternalCatalogClearsSessionMaterializations(t *testing.T) {
	tk, _, _ := setupCatalogScan(t)
	descriptor, err := external.NewExternalCatalogDescriptor("lake", "refresh-1", "iceberg-rest", "cred")
	require.NoError(t, err)
	registry := external.NewMemoryCatalogRegistry()
	require.NoError(t, registry.Put(descriptor))
	external.SetCatalogRegistry(tk.Session(), registry)
	store := external.NewMaterializedCatalogTableStore()
	external.SetMaterializedCatalogTableStore(tk.Session(), store)
	invalidator := &recordingCatalogInvalidator{}
	external.SetCatalogCacheInvalidator(tk.Session(), invalidator)
	view := external.MaterializedExternalTable{TableInfo: &metamodel.TableInfo{ExternalCatalogProfile: "lake", ExternalNamespace: "analytics", ExternalTableName: "src"}}
	require.NoError(t, store.Put(view))
	tk.MustExec("REFRESH EXTERNAL CATALOG lake")
	_, ok := store.Get("lake", "analytics", "src")
	require.False(t, ok)
	require.Equal(t, "refresh-1", invalidator.uuid)
}

type recordingCatalogInvalidator struct{ uuid string }

func (i *recordingCatalogInvalidator) InvalidateCatalog(uuid string) { i.uuid = uuid }

func TestExternalCountNull(t *testing.T) {
	t.Run("global", func(t *testing.T) {
		tk, _, _ := setupCatalogScan(t)
		tk.MustQuery("select /*+ HASH_AGG() */ count(null) from lake.analytics.src").Check(testkit.Rows("0"))
		tk.MustQuery("select count(*) from lake.analytics.src").Check(testkit.Rows("100"))
		tk.MustQuery("select count(1) from lake.analytics.src where id>100").Check(testkit.Rows("0"))
	})
	t.Run("grouped", func(t *testing.T) {
		tk, _, _ := setupCatalogScan(t)
		tk.MustQuery("select /*+ HASH_AGG() */ id%2,count(null),sum(id) from lake.analytics.src group by id%2").Sort().Check(testkit.Rows("0 0 2550", "1 0 2500"))
	})
	t.Run("parameter", func(t *testing.T) {
		tk, _, _ := setupCatalogScan(t)
		tk.MustExec("prepare c from 'select /*+ HASH_AGG() */ count(?) from lake.analytics.src'")
		tk.MustExec("set @v=1")
		tk.MustQuery("execute c using @v").Check(testkit.Rows("100"))
		tk.MustExec("set @v=null")
		tk.MustQuery("execute c using @v").Check(testkit.Rows("0"))
	})
}

func TestExternalSumWideInteger(t *testing.T) {
	const half int64 = 1 << 62
	for _, tc := range []struct {
		name string
		a, b int64
		want string
	}{
		{"positive", half, half, "9223372036854775808"},
		{"negative", -half, -half - 2, "-9223372036854775810"},
	} {
		for _, grouped := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/grouped=%t", tc.name, grouped), func(t *testing.T) {
				tk, _, id := setupExternalTopN(t, "id bigint")
				external.RegisterProvider(id, external.MockProvider{Batches: []external.ExternalBatch{
					{Columnar: &external.ColumnarBatch{RowCount: 1, TypedColumns: []external.ColumnVector{external.NewInt64ColumnVector([]int64{tc.a}, nil)}}},
					{Columnar: &external.ColumnarBatch{RowCount: 1, TypedColumns: []external.ColumnVector{external.NewInt64ColumnVector([]int64{tc.b}, nil)}}},
				}})
				if grouped {
					tk.MustQuery("select /*+ HASH_AGG() */ id%2,count(*),sum(id) from src group by id%2").Check(testkit.Rows("0 2 " + tc.want))
				} else {
					tk.MustQuery("select /*+ HASH_AGG() */ sum(id) from src").Check(testkit.Rows(tc.want))
				}
			})
		}
	}
	tk, _, id := setupExternalTopN(t, "id bigint")
	external.RegisterProvider(id, external.MockProvider{Batches: []external.ExternalBatch{{Rows: [][]types.Datum{types.MakeDatums(nil)}}}})
	tk.MustQuery("select /*+ HASH_AGG() */ sum(id) from src").Check(testkit.Rows("<nil>"))
}

func TestExternalPreservedJoinRows(t *testing.T) {
	tk, _, provider := setupCatalogScan(t)
	provider.rowsBySnapshot[1] = 6
	tk.MustExec("create table small(id bigint not null,k bigint)")
	tk.MustExec("insert into small values(1,101)")
	tk.MustExec("analyze table small")
	want := testkit.Rows("1 101", "2 <nil>", "3 <nil>", "4 <nil>", "5 <nil>", "6 <nil>")
	for _, version := range []string{"legacy", "optimized"} {
		tk.MustExec("set @@tidb_hash_join_version='" + version + "'")
		tk.MustQuery("select /*+ HASH_JOIN(f,d) */ f.id,d.k from lake.analytics.src f left join small d on f.id=d.id where f.id>=0").Sort().Check(want)
		tk.MustQuery("select /*+ HASH_JOIN(f,d) */ f.id,d.k from small d right join lake.analytics.src f on f.id=d.id where f.id>=0").Sort().Check(want)
		tk.MustQuery("select f.id,d.k from lake.analytics.src f join small d on f.id=d.id").Check(testkit.Rows("1 101"))
	}
}

func TestExternalPreparedFreshSnapshot(t *testing.T) {
	tk, _, provider := setupCatalogScan(t)
	provider.rowsBySnapshot = map[int64]int64{1: 2, 2: 3}
	tk.MustExec("prepare ps from 'select count(*) from lake.analytics.src'")
	tk.MustQuery("execute ps").Check(testkit.Rows("2"))
	provider.view.ObjectContext.SnapshotID = 2
	provider.view.ObjectContext.ManifestList = "next.avro"
	tk.MustQuery("execute ps").Check(testkit.Rows("3"))
	provider.resolveErr = external.ErrCatalogPermissionDenied
	_, err := tk.Exec("execute ps")
	require.ErrorIs(t, err, external.ErrCatalogPermissionDenied)
	provider.resolveErr = nil
	tk.MustQuery("execute ps").Check(testkit.Rows("3"))
}

func TestExternalPreparedPinsOneViewPerExecution(t *testing.T) {
	tk, _, provider := setupCatalogScan(t)
	provider.rowsBySnapshot = map[int64]int64{1: 2, 2: 3}
	tk.MustExec("prepare ps from 'select count(*) from lake.analytics.src union all select count(*) from lake.analytics.src'")
	for i := int64(1); i <= 2; i++ {
		provider.view.ObjectContext.SnapshotID = i
		provider.view.ObjectContext.ManifestList = fmt.Sprintf("manifest-%d.avro", i)
		before := provider.resolutions
		want := fmt.Sprint(provider.rowsBySnapshot[i])
		tk.MustQuery("execute ps").Check(testkit.Rows(want, want))
		require.Equal(t, before+1, provider.resolutions)
	}
}

func TestExternalReadOnlyCatalogTargets(t *testing.T) {
	tk, other, provider := setupCatalogScan(t)
	tk.MustExec("create database analytics")
	tk.MustExec("create table analytics.src(id bigint)")
	tk.MustExec("insert into analytics.src values(42)")
	tk.MustExec("create table guard(id bigint)")
	tk.MustExec("insert into guard values(17)")
	for _, sql := range []string{
		"alter table lake.analytics.src add column extra int",
		"truncate table lake.analytics.src",
		"drop table if exists guard, lake.analytics.src",
		"drop table lake.analytics.src",
		"rename table lake.analytics.src to test.x",
		"rename table guard to lake.analytics.x",
		"alter table guard rename to lake.analytics.x",
		"create index ix on lake.analytics.src(id)",
		"drop index ix on lake.analytics.src",
		"insert into lake.analytics.src values(1)",
		"replace into lake.analytics.src values(1)",
		"update lake.analytics.src set id=0",
		"delete from lake.analytics.src",
		"delete s from lake.analytics.src s join guard on s.id=guard.id",
		"update guard join lake.analytics.src s on s.id=guard.id set s.id=0",
		"drop table if exists lake.analytics.absent",
		"prepare bad from 'delete from lake.analytics.src'",
	} {
		t.Run(sql, func(t *testing.T) {
			require.ErrorContains(t, tk.ExecToErr(sql), "external table is read-only")
		})
	}
	require.Zero(t, provider.resolutions)
	other.MustQuery("select * from analytics.src").Check(testkit.Rows("42"))
	other.MustQuery("select * from test.guard").Check(testkit.Rows("17"))
	tk.MustExec("create temporary table analytics.src(id bigint)")
	tk.MustExec("insert into analytics.src values(31)")
	require.ErrorContains(t, tk.ExecToErr("drop temporary table lake.analytics.src"), "external table is read-only")
	tk.MustQuery("select * from analytics.src").Check(testkit.Rows("31"))
	tk.MustExec("insert into guard select id from lake.analytics.src where id=99")
	other.MustQuery("select * from test.guard order by id").Check(testkit.Rows("17", "99"))
}
