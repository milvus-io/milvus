package planparserv2

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPercentileExpression(t *testing.T) {
	for _, expression := range []string{"approx_percentile(price,0.25)", "percentile_cont(price, .5)", " PERCENTILE_DISC ( price , 5e-1 ) ", "percentile_cont(price, +0)", "percentile_disc(price, 1)"} {
		value, err := ParsePercentileExpression(expression)
		require.NoError(t, err, expression)
		require.NotNil(t, value)
		require.Equal(t, "price", value.Field)
	}
	for _, expression := range []string{"percentile_cont(price)", "percentile_cont(price, 0.5, 1)", "percentile_cont(price + 1, 0.5)", "percentile_disc(price, q)", "percentile_disc(price, 1/2)", "percentile_disc(price, [0.5])", "percentile_cont(price, -0.1)", "percentile_cont(price, 1.1)", "percentile_cont(price, 1e999)", "percentile_approx(price, .5)", "percentile_cont(price, .5) trailing"} {
		_, err := ParsePercentileExpression(expression)
		require.Error(t, err, expression)
	}
	value, err := ParsePercentileExpression("sum(price)")
	require.NoError(t, err)
	require.Nil(t, value)
}
