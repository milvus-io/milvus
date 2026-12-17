//go:build test && dynamic

package segments

import (
	"math"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestLoadPoolReservationSharesLegacyCapacity(t *testing.T) {
	pool := GetLoadPool()
	original := pool.Cap()
	defer pool.Resize(original)
	require.NotNil(t, pool.Changes())
	require.NoError(t, pool.Resize(1))
	slot, ok := pool.TryAcquireSlot()
	require.True(t, ok)
	defer slot.Release()
	submitted := make(chan *conc.Future[any], 1)
	entered, finish := make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(finish) })
	go func() { submitted <- pool.Submit(func() (any, error) { close(entered); <-finish; return nil, nil }) }()
	// Raising the same pool's capacity lets the legacy caller coexist with the
	// reserved slot. Neither API can bypass the common limit after shrinking it.
	require.NoError(t, pool.Resize(2))
	var future *conc.Future[any]
	select {
	case future = <-submitted:
	case <-time.After(5 * time.Second):
		t.Fatal("legacy submit did not resume after resize")
	}
	<-entered
	denied, ok := pool.TryAcquireSlot()
	require.False(t, ok)
	require.Nil(t, denied)
	require.NoError(t, pool.Resize(1))
	once.Do(func() { close(finish) })
	_, err := future.Await()
	require.NoError(t, err)
	denied, ok = pool.TryAcquireSlot()
	require.False(t, ok)
	require.Nil(t, denied)
	slot.Release()
	next, ok := pool.TryAcquireSlot()
	require.True(t, ok)
	next.Release()
}

func TestLoadPoolCapacityFallback(t *testing.T) {
	for _, value := range []string{"0", "-2", "bad", "1.5", strconv.Itoa(math.MaxInt), "999999999999999999999"} {
		require.Equal(t, 10, loadPoolSize(2, value, "5"), value)
	}
	require.Equal(t, 5, loadPoolSize(0, "5", "5"))
	require.Equal(t, 5, loadPoolSize(-3, "0", "5"))
	require.Equal(t, 14, loadPoolSize(2, "7", "5"))
	require.Equal(t, math.MaxInt, loadPoolSize(math.MaxInt, "5", "5"))
}

func TestLoadPoolInvalidStartupConfig(t *testing.T) {
	const key = "MILVUS_TEST_LOAD_POOL_COEFFICIENT"
	if value := os.Getenv(key); value != "" {
		params := paramtable.Get()
		params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))
		item := &params.CommonCfg.MiddlePriorityThreadCoreCoefficient
		require.NoError(t, params.Save(item.Key, value))
		pool := GetLoadPool()
		require.Equal(t, max(1, hardware.GetCPUNum())*paramtable.DefaultMiddlePriorityThreadCoreCoefficient, pool.Cap())
		require.NotNil(t, pool.Changes())
		pool.Release()
		return
	}
	// Fresh processes exercise sync.Once initialization, without resetting a
	// shared pool that background tasks or other tests may still reference.
	values := []string{"0", "-2", "999999999999999999999"}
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

func TestLoadPoolResizeInvalidCoefficient(t *testing.T) {
	params := paramtable.Get()
	item := &params.CommonCfg.MiddlePriorityThreadCoreCoefficient
	original := item.GetValue()
	defer func() { _ = params.Save(item.Key, original); ResizeLoadPool(&config.Event{HasUpdated: true}) }()
	cpu := max(1, hardware.GetCPUNum())
	for _, value := range []string{"0", "-2", "999999999999999999999", "bad"} {
		require.NoError(t, params.Save(item.Key, value))
		ResizeLoadPool(&config.Event{HasUpdated: true})
		require.Equal(t, cpu*paramtable.DefaultMiddlePriorityThreadCoreCoefficient, GetLoadPool().Cap(), value)
	}
	if cpu > 1 {
		require.NoError(t, params.Save(item.Key, strconv.Itoa(math.MaxInt)))
		ResizeLoadPool(&config.Event{HasUpdated: true})
		require.Equal(t, cpu*paramtable.DefaultMiddlePriorityThreadCoreCoefficient, GetLoadPool().Cap())
	}
	require.NoError(t, params.Save(item.Key, "2"))
	ResizeLoadPool(&config.Event{HasUpdated: true})
	require.Equal(t, cpu*2, GetLoadPool().Cap())
}
