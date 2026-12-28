//go:build test && dynamic

package segmentload

import (
	"math"
	"os"
	"os/exec"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestLoadPoolInvalidStartupConfig(t *testing.T) {
	const key = "MILVUS_TEST_LOAD_POOL_FACTOR"
	if value := os.Getenv(key); value != "" {
		params := paramtable.Get()
		params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))
		item := &params.QueryNodeCfg.LoadPoolSize
		require.NoError(t, params.Save(item.Key, value))
		pool := GetLoadPool()
		require.Equal(t, min(1024, 5*hardware.GetCPUNum()), pool.Cap())
		require.False(t, pool.IsClosed())
		pool.Release()
		return
	}
	// Fresh processes exercise sync.Once initialization, without resetting a
	// shared pool that background tasks or other tests may still reference.
	values := []string{"0", "-2", "4096", "999999999999999999999"}
	if hardware.GetCPUNum() > 1 {
		values = append(values, strconv.Itoa(math.MaxInt))
	}
	executable, err := os.Executable()
	require.NoError(t, err)
	for _, value := range values {
		t.Run(value, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), executable, "-test.run=^TestLoadPoolInvalidStartupConfig$", "-test.timeout=30s")
			cmd.Env = append(os.Environ(), key+"="+value)
			output, err := cmd.CombinedOutput()
			require.NoError(t, err, string(output))
		})
	}
}

func TestLoadPoolResizeFactors(t *testing.T) {
	paramtable.Init()
	pool := GetLoadPool()
	params := paramtable.Get()
	middle := &params.CommonCfg.MiddlePriorityThreadCoreCoefficient
	item := &params.QueryNodeCfg.LoadPoolSize
	defer params.Save(middle.Key, middle.GetValue())
	defer params.Reset(item.Key)
	cpu := hardware.GetCPUNum()

	require.NoError(t, params.Save(item.Key, "0.5"))
	require.Equal(t, (cpu+1)/2, pool.Cap())
	require.NoError(t, params.Save(middle.Key, "1.5"))
	require.Equal(t, (cpu+1)/2, pool.Cap())
	for _, v := range []string{"0", "-2", "4096", "999999999999999999999", "bad"} {
		require.NoError(t, params.Save(item.Key, v))
		require.Equal(t, min(1024, 5*cpu), pool.Cap(), v)
	}
	require.NoError(t, params.Save(item.Key, "2"))
	require.Equal(t, item.GetAsInt(), pool.Cap())
	require.NoError(t, params.Remove(item.Key))
	require.Equal(t, min(1024, (3*cpu+1)/2), pool.Cap())
	require.NoError(t, params.Save(middle.Key, "1"))
	require.Equal(t, min(cpu, 1024), pool.Cap())
}
