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
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const (
	footerBundleWriteEnabledKey = "common.storage.footerBundle.writeEnabled"
	footerBundleReadEnabledKey  = "common.storage.footerBundle.readEnabled"
)

func lookupCommonParamItemByKey(pt *paramtable.ComponentParam, key string) *paramtable.ParamItem {
	want := config.FormatKey(key)
	v := reflect.ValueOf(&pt.CommonCfg).Elem()
	paramItemType := reflect.TypeOf(paramtable.ParamItem{})
	for i := 0; i < v.NumField(); i++ {
		field := v.Field(i)
		if field.Type() == paramItemType && field.CanAddr() {
			item := field.Addr().Interface().(*paramtable.ParamItem)
			if config.FormatKey(item.Key) == want {
				return item
			}
		}
	}
	return nil
}

// TestF2_InitCoreFooterBundleReadSwitchUpdatesCleanly exercises existing public
// initcore entry points and hot-reload callback registration when toggling
// common.storage.footerBundle.{writeEnabled,readEnabled}.
func TestF2_InitCoreFooterBundleReadSwitchUpdatesCleanly(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()

	origWrite := pt.GetWithDefault(footerBundleWriteEnabledKey, "")
	origRead := pt.GetWithDefault(footerBundleReadEnabledKey, "")
	t.Cleanup(func() {
		if origWrite == "" {
			_ = pt.Reset(footerBundleWriteEnabledKey)
		} else {
			_ = pt.Save(footerBundleWriteEnabledKey, origWrite)
		}
		if origRead == "" {
			_ = pt.Reset(footerBundleReadEnabledKey)
		} else {
			_ = pt.Save(footerBundleReadEnabledKey, origRead)
		}
		_ = InitArrowReaderConfig(pt)
	})

	writeItem := lookupCommonParamItemByKey(pt, footerBundleWriteEnabledKey)
	require.NotNil(t, writeItem, "%s must be defined in CommonCfg", footerBundleWriteEnabledKey)
	readItem := lookupCommonParamItemByKey(pt, footerBundleReadEnabledKey)
	require.NotNil(t, readItem, "%s must be defined in CommonCfg", footerBundleReadEnabledKey)

	require.False(t, writeItem.GetAsBool(), "%s must default to false", footerBundleWriteEnabledKey)
	require.True(t, readItem.GetAsBool(), "%s must default to true", footerBundleReadEnabledKey)

	require.NoError(t, InitStorageRuntime())
	SetupCoreConfigChangelCallback()
	RegisterArrowReaderConfigWatchers(pt, "footer-bundle-test")
	RegisterLoonReaderConfigWatchers(pt, "footer-bundle-test")

	require.NoError(t, pt.Save(footerBundleReadEnabledKey, "false"))
	require.NoError(t, InitArrowReaderConfig(pt))
	require.False(t, readItem.GetAsBool())

	require.NoError(t, pt.Save(footerBundleWriteEnabledKey, "true"))
	require.True(t, writeItem.GetAsBool())
	require.False(t, readItem.GetAsBool())

	require.NoError(t, pt.Save(footerBundleReadEnabledKey, "true"))
	require.NoError(t, InitArrowReaderConfig(pt))
	require.True(t, readItem.GetAsBool())
}
