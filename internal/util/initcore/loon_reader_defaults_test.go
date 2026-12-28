// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package initcore

import (
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// newIsolatedParams returns a param table of its own, so saving loon reader
// keys in a resolve test cannot fire the hot-reload watchers other tests
// registered on the global table: those would apply the value and could
// create the process-wide reader pool, which cannot be destroyed.
func newIsolatedParams() *paramtable.ComponentParam {
	params := &paramtable.ComponentParam{}
	params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true)))
	return params
}

// withRole runs the test under the given process role and restores the
// previous one afterwards.
func withRole(t *testing.T, role string) {
	previous := paramtable.GetRole()
	paramtable.SetRole(role)
	t.Cleanup(func() { paramtable.SetRole(previous) })
}

func TestResolveLoonReaderThreadPoolSize(t *testing.T) {
	paramtable.Init()
	pt := newIsolatedParams()
	key := pt.CommonCfg.StorageReaderThreadPoolSize.Key

	cpuThreads := min(int64(4*max(1, hardware.GetCPUNum())), maxStorageReaderThreadPoolSize)
	for _, tc := range []struct {
		name, role, value string
		want              int64
		wantErr           bool
	}{
		{name: "default is auto on datanode", role: typeutil.DataNodeRole, value: "", want: cpuThreads},
		{name: "default is off on standalone", role: typeutil.StandaloneRole, value: "", want: 0},
		{name: "explicit off", role: typeutil.DataNodeRole, value: "0", want: 0},
		{name: "explicit size", role: typeutil.DataNodeRole, value: "16", want: 16},
		{name: "explicit size ignores role", role: typeutil.StandaloneRole, value: "16", want: 16},
		{name: "explicit max", role: typeutil.DataNodeRole, value: "1024", want: 1024},
		{name: "auto on datanode", role: typeutil.DataNodeRole, value: "-1", want: cpuThreads},
		{name: "auto on standalone", role: typeutil.StandaloneRole, value: "-1", want: 0},
		{name: "auto on querynode", role: typeutil.QueryNodeRole, value: "-1", want: 0},
		{name: "auto without role", role: "", value: "-1", want: 0},
		{name: "other negative", role: typeutil.DataNodeRole, value: "-2", wantErr: true},
		{name: "above max", role: typeutil.DataNodeRole, value: "1025", wantErr: true},
		{name: "would wrap int32", role: typeutil.DataNodeRole, value: "4294967296", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withRole(t, tc.role)
			if tc.value == "" {
				require.NoError(t, pt.Reset(key))
			} else {
				require.NoError(t, pt.Save(key, tc.value))
			}
			got, err := ResolveLoonReaderThreadPoolSize(pt)
			if tc.wantErr {
				assert.ErrorIs(t, err, merr.ErrParameterInvalid)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestLogLoonReaderConfig(t *testing.T) {
	paramtable.Init()
	pt := newIsolatedParams()

	withRole(t, typeutil.DataNodeRole)
	assert.NotPanics(t, func() { LogLoonReaderConfig(pt, "test") })

	// an unresolvable setting is reported instead of logged as in effect
	require.NoError(t, pt.Save(pt.CommonCfg.StorageReaderThreadPoolSize.Key, "-2"))
	assert.NotPanics(t, func() { LogLoonReaderConfig(pt, "test") })
}

// TestLoonReaderWatcherReportsSurvivingPool covers the warning for a disable
// request that cannot destroy an existing pool. The pool is faked, since a
// real one could not be torn down and would leak into later tests.
func TestLoonReaderWatcherReportsSurvivingPool(t *testing.T) {
	paramtable.Init()
	pt := newIsolatedParams()
	mockInit := mockey.Mock(InitLoonReaderConfig).Return(nil).Build()
	defer mockInit.UnPatch()
	mockEffective := mockey.Mock(EffectiveLoonReaderThreadPoolSize).Return(int32(8)).Build()
	defer mockEffective.UnPatch()

	RegisterLoonReaderConfigWatchers(pt, "test")
	assert.NotPanics(t, func() {
		require.NoError(t, pt.Save(pt.CommonCfg.StorageReaderThreadPoolSize.Key, "0"))
	})
	assert.Equal(t, 1, mockInit.Times())
}

func TestDedicatedDataNodeThreadPools(t *testing.T) {
	paramtable.Init()
	cores := hardware.GetCPUNum()
	for _, tc := range []struct {
		name, role                              string
		reader, io, commonReader, commonIO, cap string
		wantReader                              int64
		wantIO                                  int
		badReader, badIO                        bool
	}{
		{name: "dedicated defaults", role: typeutil.DataNodeRole, wantReader: min(int64(4*cores), maxStorageReaderThreadPoolSize), wantIO: 4 * cores},
		{name: "independent coefficients", role: typeutil.DataNodeRole, reader: "2", io: "3", wantReader: min(int64(2*cores), maxStorageReaderThreadPoolSize), wantIO: 3 * cores},
		{name: "caps", role: typeutil.DataNodeRole, reader: "1e100", cap: "1", wantReader: 1024, wantIO: 1},
		{name: "query node", role: typeutil.QueryNodeRole, reader: "-2", io: "NaN", wantIO: cores},
		{name: "standalone", role: typeutil.StandaloneRole, wantIO: cores},
		{name: "explicit settings", role: typeutil.DataNodeRole, reader: "NaN", io: "-1", commonReader: "13", commonIO: "2", wantReader: 13, wantIO: 2 * cores},
		{name: "explicit zero", role: typeutil.DataNodeRole, commonReader: "0", commonIO: "0", wantIO: defaultArrowIOThreadPoolCapacity},
		{name: "invalid coefficients", role: typeutil.DataNodeRole, reader: "-1", io: "-1", badReader: true, badIO: true},
		{name: "nonfinite coefficients", role: typeutil.DataNodeRole, reader: "NaN", io: "Inf", badReader: true, badIO: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withRole(t, tc.role)
			pt := newIsolatedParams()
			for key, value := range map[string]string{
				pt.CommonCfg.DataNodeReaderThreadPoolCoefficient.Key: tc.reader,
				pt.CommonCfg.DataNodeIOThreadPoolCoefficient.Key:     tc.io,
				pt.CommonCfg.StorageReaderThreadPoolSize.Key:         tc.commonReader,
				pt.CommonCfg.ArrowIOThreadPoolCoefficient.Key:        tc.commonIO,
				pt.CommonCfg.ArrowIOThreadPoolMaxCapacity.Key:        tc.cap,
			} {
				if value != "" {
					require.NoError(t, pt.Save(key, value))
				}
			}
			r, err := ResolveLoonReaderThreadPoolSize(pt)
			if tc.badReader {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tc.wantReader, r)
			}
			io, err := resolveArrowIOThreadPoolCapacity(pt)
			if tc.badIO {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tc.wantIO, io)
			}
		})
	}
}
