// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package paramtable

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/config"
)

func TestParamItemSensitivity(t *testing.T) {
	for _, test := range []struct {
		name        string
		key         string
		prefix      string
		sensitivity Sensitivity
		redacted    bool
	}{
		{name: "zero value public", key: "feature.limit"},
		{name: "auto secret name", key: "feature.password", redacted: true},
		{name: "auto sensitive prefix", key: "feature.limit", prefix: "feature.", redacted: true},
		{name: "explicit sensitive", key: "feature.limit", sensitivity: Sensitive, redacted: true},
		{name: "explicit non-sensitive name", key: "feature.password", sensitivity: NonSensitive},
		{name: "explicit non-sensitive prefix", key: "feature.limit", prefix: "feature.", sensitivity: NonSensitive},
	} {
		t.Run(test.name, func(t *testing.T) {
			manager := config.NewManager()
			if test.prefix != "" {
				manager.RegisterSensitivePrefix(test.prefix)
			}
			fallback := test.key + ".legacy"
			item := ParamItem{Key: test.key, FallbackKeys: []string{fallback}, Sensitivity: test.sensitivity}
			item.Init(manager)
			const raw = "sensitivity-value-canary"
			manager.SetConfig(fallback, raw)
			require.Equal(t, raw, item.GetValue(), "fallback consumers receive the original value")
			manager.SetConfig(item.Key, raw)
			require.Equal(t, raw, item.GetValue())
			for _, key := range []string{item.Key, fallback} {
				for _, alias := range []string{key, strings.ReplaceAll(key, ".", "/"), strings.ToUpper(strings.ReplaceAll(key, ".", "_")), config.EtcdConfigKey(key)} {
					_, value, err := manager.GetRegisteredConfig(alias)
					if test.redacted {
						require.ErrorIs(t, err, config.ErrKeySensitive)
						require.Empty(t, value)
						require.Equal(t, config.RedactedValue, manager.RedactValue(alias, raw))
					} else {
						require.NoError(t, err)
						require.Equal(t, raw, value)
						require.Equal(t, raw, manager.RedactValue(alias, raw))
					}
					require.False(t, manager.IsImmutable(alias), "sensitivity is independent of mutation restrictions")
				}
			}
		})
	}
}

func TestParamGroupDeleteDoesNotSurfaceTombstone(t *testing.T) {
	manager := config.NewManager()
	group := ParamGroup{KeyPrefix: "dynamic."}
	group.Init(manager)

	manager.SetMapConfig("dynamic.member", "value")
	assert.Equal(t, map[string]string{"member": "value"}, group.GetValue())

	manager.DeleteConfig("dynamic.member")
	assert.Empty(t, group.GetValue())
}

func TestForbiddenParamItemAllowsRuntimeOverride(t *testing.T) {
	manager := config.NewManager()
	manager.SetConfig("test.static.path", "initial")

	param := &ParamItem{
		Key:       "test.static.path",
		Forbidden: true,
		Formatter: strings.ToUpper,
	}
	param.Init(manager)
	require.Equal(t, "INITIAL", param.GetValue())

	manager.SetConfig("test.static.path", "runtime")
	require.Equal(t, "RUNTIME", param.GetValue())
}

func TestGetWithRaw_FallbackKeyCacheSuccess(t *testing.T) {
	// When primary key equals DefaultValue and a fallback key has a different value,
	// getWithRaw should return the fallback value as result but the primary key's
	// raw value for CAS, so CASCachedValue succeeds and the cache is populated.
	t.Run("primary_equals_default_fallback_exists", func(t *testing.T) {
		manager := config.NewManager()
		fallbackKey := "test.fallback.key"
		primaryKey := "test.primary.key"
		defaultVal := "100"
		fallbackVal := "200"

		// Set primary key to the default value, and fallback to a different value.
		manager.SetConfig(primaryKey, defaultVal)
		manager.SetConfig(fallbackKey, fallbackVal)

		param := &ParamItem{
			Key:          primaryKey,
			DefaultValue: defaultVal,
			FallbackKeys: []string{fallbackKey},
		}
		param.Init(manager)

		// First call: should return fallback value and cache it via CAS.
		result := param.GetAsInt()
		assert.Equal(t, 200, result)

		// Verify cache was populated (second call should hit cache).
		cached, exist := manager.GetCachedValue(primaryKey)
		assert.True(t, exist)
		assert.Equal(t, 200, cached)

		// Second call should return the same value from cache.
		result2 := param.GetAsInt()
		assert.Equal(t, 200, result2)
	})

	t.Run("primary_not_exist_fallback_exists", func(t *testing.T) {
		manager := config.NewManager()
		fallbackKey := "test.fallback.key2"
		primaryKey := "test.primary.key2"

		manager.SetConfig(fallbackKey, "300")

		param := &ParamItem{
			Key:          primaryKey,
			DefaultValue: "50",
			FallbackKeys: []string{fallbackKey},
		}
		param.Init(manager)

		result := param.GetAsInt()
		assert.Equal(t, 300, result)

		// CAS should succeed (ErrKeyNotFound branch in CASCachedValue).
		cached, exist := manager.GetCachedValue(primaryKey)
		assert.True(t, exist)
		assert.Equal(t, 300, cached)
	})

	t.Run("primary_exists_not_default_no_fallback_used", func(t *testing.T) {
		manager := config.NewManager()
		primaryKey := "test.primary.key3"
		fallbackKey := "test.fallback.key3"

		manager.SetConfig(primaryKey, "500")
		manager.SetConfig(fallbackKey, "600")

		param := &ParamItem{
			Key:          primaryKey,
			DefaultValue: "100",
			FallbackKeys: []string{fallbackKey},
		}
		param.Init(manager)

		// Primary key value != DefaultValue, so fallback is NOT used.
		result := param.GetAsInt()
		assert.Equal(t, 500, result)

		cached, exist := manager.GetCachedValue(primaryKey)
		assert.True(t, exist)
		assert.Equal(t, 500, cached)
	})

	t.Run("nothing_exists_use_default", func(t *testing.T) {
		manager := config.NewManager()

		param := &ParamItem{
			Key:          "test.primary.key4",
			DefaultValue: "42",
			FallbackKeys: []string{"test.fallback.key4"},
		}
		param.Init(manager)

		result := param.GetAsInt()
		assert.Equal(t, 42, result)
	})
}

// Pause after resolving the value but before the typed getter can cache it.
func readDuringInvalidation[T any](t *testing.T, item *ParamItem, read func() T, invalidate func()) T {
	t.Helper()
	resolved := make(chan struct{})
	resume := make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	item.Formatter = func(value string) string {
		close(resolved)
		<-resume
		return value
	}
	result := make(chan T, 1)
	go func() { result <- read() }()
	select {
	case <-resolved:
	case <-time.After(5 * time.Second):
		t.Fatal("typed read did not reach the formatter")
	}
	invalidate()
	release()
	value := <-result
	item.Formatter = nil
	_, cached := item.manager.GetCachedValue(item.Key)
	require.False(t, cached, "the in-flight read repopulated the invalidated cache")
	return value
}

func TestParamItemGetWithEpochCapturesBeforeRead(t *testing.T) {
	mgr := config.NewManager()
	mgr.SetConfig("primary", "0")
	mgr.SetConfig("fallback", "1")
	item := &ParamItem{Key: "primary", DefaultValue: "0", FallbackKeys: []string{"fallback"}}
	item.Init(mgr)
	item.Formatter = func(value string) string {
		mgr.SetConfig("fallback", "2")
		return value
	}

	before := mgr.CacheEpoch()
	value, raw, epoch := item.getWithEpoch()
	require.Equal(t, "1", value)
	require.Equal(t, "0", raw)
	require.Greater(t, mgr.CacheEpoch(), before)
	require.Equal(t, before, epoch)
	require.False(t, mgr.CASCachedValueWithEpoch(item.Key, epoch, raw, getAsInt(value)))
	_, cached := mgr.GetCachedValue(item.Key)
	require.False(t, cached)
}

func TestParamItemFallbackCacheInvalidation(t *testing.T) {
	const primary, fallback = "test.primary", "test.fallback"
	for _, tc := range []struct {
		name              string
		primary, fallback string
		change            func(*config.Manager)
		before, after     int
	}{
		{"primary missing", "", "1", func(m *config.Manager) { m.SetConfig(fallback, "2") }, 1, 2},
		{"primary equals default", "0", "1", func(m *config.Manager) { m.SetConfig(fallback, "2") }, 1, 2},
		{"fallback created", "", "", func(m *config.Manager) { m.SetConfig(fallback, "1") }, 0, 1},
		{"fallback deleted", "", "1", func(m *config.Manager) { m.DeleteConfig(fallback) }, 1, 0},
		{"primary deleted", "1", "2", func(m *config.Manager) { m.DeleteConfig(primary) }, 1, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr := config.NewManager()
			if tc.primary != "" {
				mgr.SetConfig(primary, tc.primary)
			}
			if tc.fallback != "" {
				mgr.SetConfig(fallback, tc.fallback)
			}
			item := &ParamItem{Key: primary, DefaultValue: "0", FallbackKeys: []string{fallback}}
			item.Init(mgr)
			got := readDuringInvalidation(t, item, item.GetAsInt, func() { tc.change(mgr) })
			require.Equal(t, tc.before, got)
			require.Equal(t, tc.after, item.GetAsInt())
			cached, ok := mgr.GetCachedValue(primary)
			require.True(t, ok)
			require.Equal(t, tc.after, cached)
		})
	}
}

func TestParamItemFallbackCacheFileRefresh(t *testing.T) {
	filename := filepath.Join(t.TempDir(), "milvus.yaml")
	require.NoError(t, os.WriteFile(filename, []byte("fallback: 1s\n"), 0o600))
	mgr := config.NewManager()
	t.Cleanup(mgr.Close)
	source := config.NewFileSource(&config.FileInfo{Files: []string{filename}})
	require.NoError(t, mgr.AddSource(source))
	item := &ParamItem{Key: "primary", DefaultValue: "0s", FallbackKeys: []string{"fallback"}}
	item.Init(mgr)
	got := readDuringInvalidation(t, item, item.GetAsDurationByParse, func() {
		require.NoError(t, os.WriteFile(filename, []byte("fallback: 2s\n"), 0o600))
		_, err := source.GetConfigurations()
		require.NoError(t, err)
	})
	require.Equal(t, time.Second, got)
	require.Equal(t, 2*time.Second, item.GetAsDurationByParse())
	cached, ok := mgr.GetCachedValue(item.Key)
	require.True(t, ok)
	require.Equal(t, 2*time.Second, cached)
	require.Equal(t, cached, item.GetAsDurationByParse(), "cache hit after refresh")
}

func TestParamItemFallbackCacheTempValue(t *testing.T) {
	mgr := config.NewManager()
	mgr.SetConfig("fallback", "1")
	item := &ParamItem{Key: "primary", DefaultValue: "0", FallbackKeys: []string{"fallback"}}
	item.Init(mgr)
	got := readDuringInvalidation(t, item, item.GetAsUint16, func() { item.SwapTempValue("2") })
	require.Equal(t, uint16(1), got)
	require.Equal(t, uint16(2), item.GetAsUint16())
	require.Equal(t, uint16(2), item.GetAsUint16(), "cache hit")
	item.SwapTempValue("")
	require.Equal(t, uint16(1), item.GetAsUint16())
}

func TestParamItemFallbackCacheDurationUnits(t *testing.T) {
	mgr := config.NewManager()
	mgr.SetConfig("fallback", "1")
	item := &ParamItem{Key: "primary", DefaultValue: "0", FallbackKeys: []string{"fallback"}}
	item.Init(mgr)

	checkCached := func(unit, want time.Duration) {
		t.Helper()
		formats := 0
		item.Formatter = func(value string) string {
			formats++
			return value
		}
		require.Equal(t, want, item.GetAsDuration(unit))
		cached, ok := mgr.GetCachedValue(item.Key)
		require.True(t, ok)
		require.Equal(t, cachedDuration{unit: unit, value: want}, cached)
		require.Equal(t, want, item.GetAsDuration(unit))
		require.Equal(t, 1, formats, "the second read should hit the cache")
	}

	got := readDuringInvalidation(t, item, func() time.Duration {
		return item.GetAsDuration(time.Millisecond)
	}, func() { mgr.SetConfig("fallback", "2") })
	require.Equal(t, time.Millisecond, got)
	checkCached(time.Millisecond, 2*time.Millisecond)

	// The millisecond entry must miss when the next reader asks for seconds.
	got = readDuringInvalidation(t, item, func() time.Duration {
		return item.GetAsDuration(time.Second)
	}, func() { mgr.SetConfig("fallback", "3") })
	require.Equal(t, 2*time.Second, got)
	checkCached(time.Second, 3*time.Second)
	checkCached(time.Millisecond, 3*time.Millisecond)
}

func TestParamItemFallbackCacheInvalidDuration(t *testing.T) {
	mgr := config.NewManager()
	mgr.SetConfig("fallback", "invalid")
	item := &ParamItem{Key: "primary", DefaultValue: "1s", FallbackKeys: []string{"fallback"}}
	item.Init(mgr)
	got := readDuringInvalidation(t, item, item.GetAsDurationByParse, func() {
		mgr.SetConfig("fallback", "2s")
	})
	require.Equal(t, time.Second, got)
	require.Equal(t, 2*time.Second, item.GetAsDurationByParse())
}

func TestParamItemFallbackCacheConcurrent(t *testing.T) {
	mgr := config.NewManager()
	item := &ParamItem{Key: "primary", DefaultValue: "0", FallbackKeys: []string{"fallback"}}
	item.Init(mgr)
	const updates = 500
	var readers sync.WaitGroup
	start := make(chan struct{})
	for range 4 {
		readers.Go(func() {
			<-start
			for range updates {
				item.GetAsInt()
			}
		})
	}
	close(start)
	for i := 1; i <= updates; i++ {
		mgr.SetConfig("fallback", strconv.Itoa(i))
	}
	readers.Wait()
	require.Equal(t, updates, item.GetAsInt())
	cached, ok := mgr.GetCachedValue(item.Key)
	require.True(t, ok)
	require.Equal(t, updates, cached)
}

func TestGetAsDuration_UnitIsPartOfCacheKey(t *testing.T) {
	// GetAsDuration caches the converted time.Duration. The unit takes part in the
	// conversion, so a value cached for one unit must never be served to a caller
	// asking for another unit. QueryCoordCfg.BrokerTimeout ("5000") is read at
	// time.Millisecond by the coordinator brokers and at time.Second by the
	// querycoordv2 observers, so both orders happen in a real process.
	const rawValue = "5000"

	type read struct {
		unit     time.Duration
		expected time.Duration
	}

	millis := read{unit: time.Millisecond, expected: 5 * time.Second}
	seconds := read{unit: time.Second, expected: 5000 * time.Second}

	cases := []struct {
		name  string
		key   string
		reads []read
	}{
		{name: "millisecond_first", key: "test.duration.unit.ms_first", reads: []read{millis, seconds, millis}},
		{name: "second_first", key: "test.duration.unit.s_first", reads: []read{seconds, millis, seconds}},
		{name: "alternating", key: "test.duration.unit.alternating", reads: []read{millis, seconds, millis, seconds}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			manager := config.NewManager()
			manager.SetConfig(tc.key, rawValue)

			param := &ParamItem{Key: tc.key, DefaultValue: rawValue}
			param.Init(manager)

			for i, r := range tc.reads {
				assert.Equal(t, r.expected, param.GetAsDuration(r.unit),
					"read #%d at unit %v returned a duration converted with a different unit", i, r.unit)
			}
		})
	}

	t.Run("survives_config_refresh", func(t *testing.T) {
		// A config refresh evicts the cache; repopulating it must not let whichever
		// unit happens to read first win again.
		key := "test.duration.unit.refresh"
		manager := config.NewManager()
		manager.SetConfig(key, rawValue)

		param := &ParamItem{Key: key, DefaultValue: rawValue}
		param.Init(manager)

		assert.Equal(t, 5*time.Second, param.GetAsDuration(time.Millisecond))
		assert.Equal(t, 5000*time.Second, param.GetAsDuration(time.Second))

		manager.SetConfig(key, "7000")
		manager.EvictCachedValue(key)

		assert.Equal(t, 7000*time.Second, param.GetAsDuration(time.Second))
		assert.Equal(t, 7*time.Second, param.GetAsDuration(time.Millisecond))
	})
}

func TestIsSetByUser(t *testing.T) {
	newItem := func(manager *config.Manager) *ParamItem {
		item := &ParamItem{
			Key:          "test.issetbyuser.key",
			DefaultValue: "0",
			Formatter: func(v string) string {
				if v == "0" {
					return "8"
				}
				return v
			},
		}
		item.Init(manager)
		return item
	}

	t.Run("absent key is not set", func(t *testing.T) {
		item := newItem(config.NewManager())
		assert.False(t, item.IsSetByUser())
		assert.Equal(t, 8, item.GetAsInt(), "the derived value is still what callers read")
	})

	t.Run("value equal to the default is not set", func(t *testing.T) {
		manager := config.NewManager()
		manager.SetConfig("test.issetbyuser.key", "0")
		item := newItem(manager)
		assert.False(t, item.IsSetByUser(),
			"a configured 0 asks for the derived value, which is not a choice of value")
	})

	t.Run("value different from the default is set", func(t *testing.T) {
		manager := config.NewManager()
		manager.SetConfig("test.issetbyuser.key", "3")
		item := newItem(manager)
		assert.True(t, item.IsSetByUser())
		assert.Equal(t, 3, item.GetAsInt())
	})

	t.Run("follows later updates", func(t *testing.T) {
		manager := config.NewManager()
		item := newItem(manager)
		assert.False(t, item.IsSetByUser())
		manager.SetConfig("test.issetbyuser.key", "5")
		assert.True(t, item.IsSetByUser())
	})
}

func TestGetAsSize(t *testing.T) {
	cases := []struct {
		raw      string
		expected int64
	}{
		{raw: "2GB", expected: 2 * 1024 * 1024 * 1024},
		{raw: "3g", expected: 3 * 1024 * 1024 * 1024},
		{raw: "32m", expected: 32 * 1024 * 1024},
		{raw: "64MB", expected: 64 * 1024 * 1024},
		{raw: "16kb", expected: 16 * 1024},
		{raw: "8K", expected: 8 * 1024},
		{raw: "4096", expected: 4096},
		{raw: "invalid", expected: 0},
		{raw: "10xgb", expected: 0},
	}

	manager := config.NewManager()
	param := &ParamItem{Key: "test.size.value", DefaultValue: "32m"}
	param.Init(manager)

	assert.Equal(t, int64(32*1024*1024), param.GetAsSize())
	cached, ok := manager.GetCachedValue(param.Key)
	require.True(t, ok)
	assert.Equal(t, cachedSize(32*1024*1024), cached)
	assert.Equal(t, int64(32*1024*1024), param.GetAsSize())

	for _, tc := range cases {
		manager.SetConfig(param.Key, tc.raw)
		assert.Equal(t, tc.expected, param.GetAsSize(), "raw=%s", tc.raw)
		assert.Equal(t, tc.expected, param.GetAsSize(), "cached raw=%s", tc.raw)
	}

	// Ensure GetAsSize and GetAsInt64 do not reuse each other's cached type.
	manager.SetConfig(param.Key, "4096")
	assert.Equal(t, int64(4096), param.GetAsInt64())
	assert.Equal(t, int64(4096), param.GetAsSize())
}
