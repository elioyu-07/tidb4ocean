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

// BenchmarkP3SQLShapesEquivalent compares pushdown with the same SQL work
// performed above a plain reader.  The latter models the P3-pre path more
// fairly than the diagnostic benchmark above: filter/limit CPU and output
// cardinality are included on both sides.
func BenchmarkP3SQLShapesEquivalent(b *testing.B) {
	store, decoder := p3BenchFixture(10000)
	type shape struct {
		options     PushdownOptions
		upperFilter func([]types.Datum) (bool, error)
		upperLimit  int64
	}
	shapes := map[string]shape{
		"full_scan":  {},
		"projection": {options: PushdownOptions{Projection: []int{0}}},
		"filter_equality": {
			options: PushdownOptions{Filter: func(row []types.Datum) (bool, error) {
				return row[0].GetInt64() == 4242, nil
			}},
			upperFilter: func(row []types.Datum) (bool, error) { return row[0].GetInt64() == 4242, nil },
		},
		"filter_range": {
			options: PushdownOptions{Filter: func(row []types.Datum) (bool, error) {
				return row[0].GetInt64() >= 5000, nil
			}},
			upperFilter: func(row []types.Datum) (bool, error) { return row[0].GetInt64() >= 5000, nil },
		},
		"limit": {
			options:    PushdownOptions{Limit: 100},
			upperLimit: 100,
		},
		"partial_residual": {
			options: PushdownOptions{Filter: func(row []types.Datum) (bool, error) {
				return row[0].GetInt64()%2 == 0, nil
			}},
			upperFilter: func(row []types.Datum) (bool, error) { return row[0].GetInt64()%2 == 0, nil },
		},
	}
	for name, testShape := range shapes {
		b.Run(name+"/p3_pushdown", func(b *testing.B) {
			b.ReportAllocs()
			rowsPerOp := int64(0)
			for i := 0; i < b.N; i++ {
				reader := NewReaderWithPushdown(store, []string{"bench.parquet"}, testShape.options, decoder, 0)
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

		b.Run(name+"/pre_upper_filter", func(b *testing.B) {
			b.ReportAllocs()
			rowsPerOp := int64(0)
			for i := 0; i < b.N; i++ {
				reader := NewReader(store, []string{"bench.parquet"}, testShape.options.Projection, decoder, 0)
				if err := reader.Open(context.Background()); err != nil {
					b.Fatal(err)
				}
				accepted := int64(0)
				stop := false
				for {
					batch, err := reader.Next(context.Background())
					if err == io.EOF {
						break
					}
					if err != nil {
						b.Fatal(err)
					}
					for _, row := range batch.Rows {
						if testShape.upperLimit > 0 && accepted >= testShape.upperLimit {
							stop = true
							break
						}
						keep := true
						if testShape.upperFilter != nil {
							keep, err = testShape.upperFilter(row)
							if err != nil {
								b.Fatal(err)
							}
						}
						if keep {
							accepted++
						}
					}
					if stop {
						break
					}
				}
				rowsPerOp += accepted
				if err := reader.Close(); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(rowsPerOp)/float64(b.N), "rows/op")
		})
	}
}
