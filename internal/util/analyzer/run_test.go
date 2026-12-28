package analyzer

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/util/analyzer/interfaces"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type runTestAnalyzer struct{ Analyzer }

func (*runTestAnalyzer) NewTokenStream(string) (interfaces.TokenStream, error) { panic("unpatched") }
func (*runTestAnalyzer) Destroy()                                              { panic("unpatched") }

func TestRunAnalyzerEmbeddedNUL(t *testing.T) {
	const input = "\x00é\x00\x00z\x00"
	for _, tc := range []struct {
		params       string
		tokens       []string
		starts, ends []int64
	}{
		{`{"tokenizer":"standard"}`, []string{"é", "z"}, []int64{1, 5}, []int64{3, 6}},
		{`{"tokenizer":"whitespace"}`, []string{input}, []int64{0}, []int64{7}},
	} {
		for _, detail := range []bool{false, true} {
			results, err := Run(t.Context(), tc.params, [][]byte{[]byte(input)}, detail, true)
			require.NoError(t, err)
			tokens := results[0].GetTokens()
			require.Len(t, tokens, len(tc.tokens))
			for i, want := range tc.tokens {
				require.Equal(t, want, tokens[i].GetToken())
				require.Equal(t, typeutil.HashString2LessUint32(want), tokens[i].GetHash())
				if detail {
					require.Equal(t, tc.starts[i], tokens[i].GetStartOffset())
					require.Equal(t, tc.ends[i], tokens[i].GetEndOffset())
					require.Equal(t, int64(i), tokens[i].GetPosition())
				}
			}
		}
	}
	_, err := Run(t.Context(), "{}", [][]byte{{'a', 0, 0xff}}, false, false)
	require.ErrorContains(t, err, "invalid utf-8")
}

func TestRunAnalyzerResources(t *testing.T) {
	for _, detail := range []bool{false, true} {
		results, err := Run(context.Background(), `{"tokenizer":"standard"}`, [][]byte{[]byte("Hello world"), {}}, detail, true)
		require.NoError(t, err)
		require.Equal(t, "Hello", results[0].Tokens[0].Token)
		require.NotZero(t, results[0].Tokens[0].Hash)
		require.Empty(t, results[1].Tokens)
	}
	_, err := Run(context.Background(), `{"tokenizer":"unknown"}`, nil, false, false)
	require.Error(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = Run(ctx, "{}", nil, false, false)
	require.ErrorIs(t, err, context.Canceled)
	for _, cancelAfterCreate := range []bool{false, true} {
		mockey.PatchConvey("resources released on failure", t, func() {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			mockey.Mock(NewAnalyzer).To(func(_ string, extra string) (Analyzer, error) {
				require.JSONEq(t, `{"resource_map":{"dict":9007199254740993},"check_file_access":true}`, extra)
				if cancelAfterCreate {
					cancel()
				}
				return &runTestAnalyzer{}, nil
			}).Build()
			destroy := mockey.Mock((*runTestAnalyzer).Destroy).Return().Build()
			stream := mockey.Mock((*runTestAnalyzer).NewTokenStream).Return(nil, merr.ErrServiceUnavailable).Build()
			_, err := Run(ctx, "{}", [][]byte{[]byte("hello")}, false, false, `{"resource_map":{"dict":9007199254740993}}`)
			require.Error(t, err)
			require.Equal(t, 1, destroy.Times())
			if cancelAfterCreate {
				require.ErrorIs(t, err, context.Canceled)
				require.Zero(t, stream.Times())
			}
		})
	}
}
