package metricsutil

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestObservePhysicalDedupDrop(t *testing.T) {
	paramtable.Init()
	scan := NewScanMetrics(types.PChannelInfo{Name: t.Name()})
	scanner := scan.NewScannerMetrics()
	scanner.ObservePhysicalDedupDrop(false)
	scanner.ObservePhysicalDedupDrop(true)
	scanner.ObservePhysicalDedupDrop(true)
	scanner.Close()

	drops := metrics.WALIdempotencyReaderDedupDropTotal.MustCurryWith(scan.constLabel)
	require.Equal(t, float64(1), testutil.ToFloat64(drops.WithLabelValues(metrics.WALScannerModelCatchup)))
	require.Equal(t, float64(2), testutil.ToFloat64(drops.WithLabelValues(metrics.WALScannerModelTailing)))
	scan.Close()
	require.False(t, drops.DeleteLabelValues(metrics.WALScannerModelCatchup))
	require.False(t, drops.DeleteLabelValues(metrics.WALScannerModelTailing))
}
