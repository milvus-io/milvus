package dql

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
)

func TestRangeAndIterativeFilterSearchType(t *testing.T) {
	for _, tc := range []struct {
		name   string
		params string
		hints  string
	}{
		{name: "range", params: `{"radius":10}`},
		{name: "range interval", params: `{"radius":10,"range_filter":1}`},
		{name: "iterative hint", params: `{}`, hints: iterativeFilterKey},
		{name: "iterative JSON hint", params: `{"hints":"iterative_filter"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info, err := parseSearchInfo([]*commonpb.KeyValuePair{
				{Key: TopKKey, Value: "129"},
				{Key: ParamsKey, Value: tc.params},
				{Key: common.HintsKey, Value: tc.hints},
			}, nil, nil, false)
			require.NoError(t, err)
			require.Equal(t, internalpb.SearchType_DEFAULT, info.DetermineSearchType(false))
			require.Equal(t, internalpb.SearchType_DEFAULT, info.DetermineSearchType(true))
		})
	}
}

func TestParseAndStripReduceStreamOverrides(t *testing.T) {
	t.Run("strips keys from JSON params before Knowhere", func(t *testing.T) {
		info, err := parseSearchInfo([]*commonpb.KeyValuePair{
			{Key: TopKKey, Value: "100"},
			{Key: ParamsKey, Value: `{"ef":128,"reduce_stream_mode":"stream_ann_iter","iter_batch_size":64,"iter_prefill":true}`},
		}, nil, nil, false)
		require.NoError(t, err)
		require.Equal(t, reduce.SearchStreamOverrides{
			Mode:         reduce.SearchStreamModeAnnIter,
			BatchSize:    64,
			HasBatchSize: true,
			Prefill:      true,
			HasPrefill:   true,
		}, info.streamOverrides)

		cleaned := info.planInfo.GetSearchParams()
		require.Equal(t, int64(128), gjson.Get(cleaned, "ef").Int())
		require.False(t, gjson.Get(cleaned, reduceStreamModeKey).Exists())
		require.False(t, gjson.Get(cleaned, iterBatchSizeKey).Exists())
		require.False(t, gjson.Get(cleaned, iterPrefillKey).Exists())
	})

	t.Run("parses top-level KV overrides", func(t *testing.T) {
		info, err := parseSearchInfo([]*commonpb.KeyValuePair{
			{Key: TopKKey, Value: "50"},
			{Key: ParamsKey, Value: `{"ef":64}`},
			{Key: reduceStreamModeKey, Value: "batch"},
			{Key: iterBatchSizeKey, Value: "32"},
			{Key: iterPrefillKey, Value: "false"},
		}, nil, nil, false)
		require.NoError(t, err)
		require.Equal(t, reduce.SearchStreamOverrides{
			Mode:         reduce.SearchStreamModeBatch,
			BatchSize:    32,
			HasBatchSize: true,
			Prefill:      false,
			HasPrefill:   true,
		}, info.streamOverrides)
		require.Equal(t, `{"ef":64}`, info.planInfo.GetSearchParams())
	})

	t.Run("rejects invalid override values", func(t *testing.T) {
		for _, params := range []string{
			`{"reduce_stream_mode":"invalid_mode"}`,
			`{"iter_batch_size":-2}`,
			`{"iter_batch_size":1.5}`,
			`{"iter_prefill":"maybe"}`,
		} {
			_, err := parseSearchInfo([]*commonpb.KeyValuePair{
				{Key: TopKKey, Value: "10"},
				{Key: ParamsKey, Value: params},
			}, nil, nil, false)
			require.Error(t, err, "params=%s", params)
		}
	})
}
