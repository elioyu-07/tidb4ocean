package parquet

import (
	"context"
	"encoding/binary"
	"io"
	"testing"

	"github.com/pingcap/tidb/pkg/external"
	"github.com/pingcap/tidb/pkg/types"
)

// These microbenchmarks model the SQL shapes used by the P3 acceptance
// matrix. The decoder is deterministic and in-memory so the comparison
// isolates scan planning/filter/projection/limit work from network variance.
type p3BenchDecoder struct{ batch external.ExternalBatch }

func (d p3BenchDecoder) Decode(context.Context, string, Footer, []int) ([]external.ExternalBatch, error) {
	return []external.ExternalBatch{d.batch}, nil
}

type p3BenchStore struct{ object []byte }

func (s p3BenchStore) Size(context.Context, string) (int64, error) { return int64(len(s.object)), nil }
func (s p3BenchStore) ReadRange(_ context.Context, _ string, offset, length int64) ([]byte, error) {
	return s.object[offset : offset+length], nil
}

func p3BenchFixture(rows int) (ObjectStore, Decoder) {
	object := make([]byte, 4+2+4+4)
	copy(object[:4], "PAR1")
	copy(object[4:6], "ok")
	binary.LittleEndian.PutUint32(object[6:10], 2)
	copy(object[10:], "PAR1")
	data := make([][]types.Datum, rows)
	for i := range data {
		data[i] = []types.Datum{types.NewIntDatum(int64(i)), types.NewIntDatum(int64(i * 2))}
	}
	return p3BenchStore{object: object}, p3BenchDecoder{batch: external.ExternalBatch{Rows: data}}
}

func BenchmarkP3SQLShapes(b *testing.B) {
	store, decoder := p3BenchFixture(10000)
	shapes := map[string]PushdownOptions{
		"full_scan":        {},
		"projection":       {Projection: []int{0}},
		"filter_equality":  {Filter: func(row []types.Datum) (bool, error) { return row[0].GetInt64() == 4242, nil }},
		"filter_range":     {Filter: func(row []types.Datum) (bool, error) { return row[0].GetInt64() >= 5000, nil }},
		"limit":            {Limit: 100},
		"partial_residual": {Filter: func(row []types.Datum) (bool, error) { return row[0].GetInt64()%2 == 0, nil }},
	}
	for name, options := range shapes {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			rowsPerOp := int64(0)
			for i := 0; i < b.N; i++ {
				reader := NewReaderWithPushdown(store, []string{"bench.parquet"}, options, decoder, 0)
				if err := reader.Open(context.Background()); err != nil {
					b.Fatal(err)
				}
				for {
					batch, err := reader.Next(context.Background())
					if err == io.EOF {
						break
					}
					if err != nil {
						b.Fatal(err)
					}
					rowsPerOp += int64(len(batch.Rows))
				}
				if err := reader.Close(); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(rowsPerOp)/float64(b.N), "rows/op")
		})
	}
}
