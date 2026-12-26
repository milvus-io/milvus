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
package config

import (
	"os"
	"strings"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// DefaultEnvPrefix is the default prefix for environment variables
const DefaultEnvPrefix = "MILVUS_CONF_"

const environmentSourceName = "EnvironmentSource"

type EnvSource struct {
	configs      *typeutil.ConcurrentMap[string, string]
	KeyFormatter func(string) string
	prefix       string
}

func NewEnvSource(keyFormatter func(string) string) EnvSource {
	return newEnvSource(keyFormatter, os.Environ())
}

func newEnvSource(keyFormatter func(string) string, env []string) EnvSource {
	es := EnvSource{
		configs:      typeutil.NewConcurrentMap[string, string](),
		KeyFormatter: keyFormatter,
		prefix:       DefaultEnvPrefix,
	}

	insert := func(entry string) {
		key, value, ok := strings.Cut(entry, "=")
		if !ok {
			return
		}
		es.configs.Insert(key, value)
		es.configs.Insert(keyFormatter(key), value)
	}
	for _, entry := range env {
		insert(entry)
	}

	// Apply aliases last so MILVUS_CONF_MINIO_PORT overrides MINIO_PORT
	// regardless of the order in which the process inherited them.
	for _, entry := range env {
		if alias, ok := strings.CutPrefix(entry, es.prefix); ok {
			insert(alias)
		}
	}
	return es
}

// GetConfigurationByKey implements ConfigSource
func (es EnvSource) GetConfigurationByKey(key string) (string, error) {
	value, ok := es.configs.Get(key)

	if !ok {
		return "", errors.Wrap(ErrKeyNotFound, key) // fmt.Errorf("key not found: %s", key)
	}

	return value, nil
}

// GetConfigurations implements ConfigSource
func (es EnvSource) GetConfigurations() (map[string]string, error) {
	configMap := make(map[string]string)
	es.configs.Range(func(k, v string) bool {
		configMap[k] = v
		return true
	})

	return configMap, nil
}

// GetPriority implements ConfigSource
func (es EnvSource) GetPriority() int {
	return NormalPriority
}

// GetSourceName implements ConfigSource
func (es EnvSource) GetSourceName() string {
	return environmentSourceName
}

func (es EnvSource) SetManager(m ConfigManager) {
}

func (es EnvSource) SetEventHandler(eh EventHandler) {
}

func (es EnvSource) UpdateOptions(opts Options) {
}

func (es EnvSource) Close() {
}
