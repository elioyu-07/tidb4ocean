package parquet

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

type columnarFixture struct {
	Name string
	Path string
	Tags []string
}

func columnarFixtureManifest() []columnarFixture {
	return []columnarFixture{
		{Name: "primitive", Path: "../../../lightning/pkg/importer/testdata/test.parquet", Tags: []string{"primitive", "null"}},
		{Name: "dictionary_page_index", Path: "testdata/indexed_dictionary_bloom_page_index.parquet", Tags: []string{"dictionary", "bloom", "page-index"}},
		{Name: "multi_page", Path: "testdata/indexed_multi_page.parquet", Tags: []string{"multi-page", "page-v1"}},
		{Name: "multi_page_v2", Path: "testdata/indexed_multi_page_v2.parquet", Tags: []string{"multi-page", "page-v2"}},
		{Name: "sparse_dictionary", Path: "testdata/indexed_sparse_dictionary_bloom.parquet", Tags: []string{"dictionary", "bloom"}},
	}
}

func TestColumnarFixtureManifestIsComplete(t *testing.T) {
	manifest := columnarFixtureManifest()
	require.NotEmpty(t, manifest)
	seen := make(map[string]struct{}, len(manifest))
	tags := make(map[string]struct{})
	for _, fixture := range manifest {
		require.NotEmpty(t, fixture.Name)
		require.NotEmpty(t, fixture.Path)
		require.NotContains(t, seen, fixture.Name)
		seen[fixture.Name] = struct{}{}
		_, err := os.Stat(filepath.Clean(fixture.Path))
		require.NoErrorf(t, err, "fixture %s (%s) must exist", fixture.Name, fixture.Path)
		for _, tag := range fixture.Tags {
			tags[tag] = struct{}{}
		}
	}
	for _, required := range []string{"primitive", "null", "dictionary", "bloom", "page-index", "multi-page", "page-v1", "page-v2"} {
		_, ok := tags[required]
		require.Truef(t, ok, "fixture manifest missing %s coverage", required)
	}
}
