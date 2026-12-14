package planparserv2

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestPercentileExpression(t *testing.T) {
	for _, expression := range []string{"approx_percentile(price,0.25)", "percentile_cont(price, .5)", " PERCENTILE_DISC ( price , 5e-1 ) ", "percentile_cont(price, +0)", "percentile_disc(price, 1)"} {
		value, err := ParsePercentileExpression(expression)
		require.NoError(t, err, expression)
		require.NotNil(t, value)
		require.Equal(t, "price", value.Field)
	}
	for _, expression := range []string{"percentile_cont(price)", "percentile_cont(price, 0.5, 1)", "percentile_cont(price + 1, 0.5)", "percentile_disc(price, q)", "percentile_disc(price, 1/2)", "percentile_disc(price, [0.5])", "percentile_cont(price, -0.1)", "percentile_cont(price, 1.1)", "percentile_cont(price, 1.0000000000000002)", "percentile_cont(price, 1e999)", "percentile_approx(price, .5)", "percentile_cont(price, .5) trailing"} {
		_, err := ParsePercentileExpression(expression)
		require.Error(t, err, expression)
	}
	value, err := ParsePercentileExpression("sum(price)")
	require.NoError(t, err)
	require.Nil(t, value)
}

func TestPercentileExpressionParsesFloat64(t *testing.T) {
	for expression, fraction := range map[string]float64{
		"percentile_cont(ts, 0.15)":                      0.15,
		"percentile_disc(price, 7e-2)":                   0.07,
		"percentile_disc(price, 0.07000000000000000001)": 0.07,
		"percentile_disc(price, 1e-60)":                  1e-60,
	} {
		value, err := ParsePercentileExpression(expression)
		require.NoError(t, err, expression)
		require.Equal(t, fraction, value.Percentile)
	}
}

func TestPercentileBucketArgument(t *testing.T) {
	for expression, buckets := range map[string]uint32{
		"approx_percentile(price, 0.95)":        0,
		"approx_percentile(price, 0.95, 1)":     1,
		"approx_percentile(price, 0.95, 512)":   512,
		"approx_percentile(price, 0.95, 65536)": 65536,
	} {
		value, err := ParsePercentileExpression(expression)
		require.NoError(t, err, expression)
		require.Equal(t, buckets, value.Buckets)
	}
	for _, expression := range []string{
		"percentile_cont(price, 0.95, 512)",
		"percentile_disc(price, 0.95, 512)",
		"approx_percentile(price, 0.95, 512, 512)",
		"approx_percentile(price, 0.95, 0)",
		"approx_percentile(price, 0.95, -1)",
		"approx_percentile(price, 0.95, 65537)",
		"approx_percentile(price, 0.95, 512.0)",
		"approx_percentile(price, 0.95, 1 + 1)",
	} {
		_, err := ParsePercentileExpression(expression)
		require.ErrorIs(t, err, merr.ErrParameterInvalid, expression)
	}
}
