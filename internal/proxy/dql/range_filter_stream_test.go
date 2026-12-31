package dql

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
)

func TestRangeSearchType(t *testing.T) {
	for _, tc := range []struct {
		name   string
		params string
	}{
		{name: "range", params: `{"radius":10}`},
		{name: "range interval", params: `{"radius":10,"range_filter":1}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info, err := parseSearchInfo([]*commonpb.KeyValuePair{
				{Key: TopKKey, Value: "129"},
				{Key: ParamsKey, Value: tc.params},
			}, nil, nil, false)
			require.NoError(t, err)
			require.Equal(t, internalpb.SearchType_DEFAULT, info.DetermineSearchType(false))
			require.Equal(t, internalpb.SearchType_DEFAULT, info.DetermineSearchType(true))
		})
	}
}
