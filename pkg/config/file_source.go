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

package config

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"gopkg.in/yaml.v2"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
)

type FileSource struct {
	sync.RWMutex
	files   []string
	configs map[string]string

	updateMu        sync.Mutex
	configRefresher *refresher
	manager         ConfigManager
}

func NewFileSource(fileInfo *FileInfo) *FileSource {
	fs := &FileSource{
		files:   fileInfo.Files,
		configs: make(map[string]string),
	}
	fs.configRefresher = newRefresher(fileInfo.RefreshInterval, fs.loadFromFile)
	return fs
}

// GetConfigurationByKey implements ConfigSource
func (fs *FileSource) GetConfigurationByKey(key string) (string, error) {
	fs.RLock()
	v, ok := fs.configs[key]
	fs.RUnlock()
	if !ok {
		return "", errors.Wrap(ErrKeyNotFound, key) // fmt.Errorf("key not found: %s", key)
	}
	return v, nil
}

// GetConfigurations implements ConfigSource
func (fs *FileSource) GetConfigurations() (map[string]string, error) {
	configMap := make(map[string]string)

	err := fs.loadFromFile()
	if err != nil {
		return nil, err
	}

	fs.configRefresher.start(fs.GetSourceName())

	fs.RLock()
	for k, v := range fs.configs {
		configMap[k] = v
	}
	fs.RUnlock()
	return configMap, nil
}

// GetPriority implements ConfigSource
func (fs *FileSource) GetPriority() int {
	return LowPriority
}

// GetSourceName implements ConfigSource
func (fs *FileSource) GetSourceName() string {
	return "FileSource"
}

func (fs *FileSource) Close() {
	fs.configRefresher.stop()
}

func (fs *FileSource) SetManager(m ConfigManager) {
	fs.Lock()
	defer fs.Unlock()
	fs.manager = m
}

func (fs *FileSource) SetEventHandler(eh EventHandler) {
	fs.Lock()
	defer fs.Unlock()
	fs.configRefresher.SetEventHandler(eh)
}

func (fs *FileSource) UpdateOptions(opts Options) {
	if opts.FileInfo == nil {
		return
	}

	fs.Lock()
	defer fs.Unlock()
	fs.files = opts.FileInfo.Files
}

// FileLoadDiagnostic names the failing operation and file without disclosing
// configuration values that can appear in the underlying parser error.
func FileLoadDiagnostic(err error) string {
	var pathErr *os.PathError
	switch {
	case errors.As(err, &pathErr):
		return fmt.Sprintf("failed to %s %q", pathErr.Op, pathErr.Path)
	case errors.Is(err, ErrAllConfigFilesNotExist):
		return "configuration file not found"
	default:
		return "failed to load local configuration"
	}
}

func (fs *FileSource) loadFromFile() error {
	newConfig := make(map[string]string)
	var configFiles []string

	fs.RLock()
	configFiles = fs.files
	fs.RUnlock()

	notExistsNum := 0
	for _, configFile := range configFiles {
		if _, err := os.Stat(configFile); err != nil {
			if os.IsNotExist(err) {
				notExistsNum++
				continue
			}
			return err
		}

		ext := filepath.Ext(configFile)
		if len(ext) == 0 || (ext[1:] != "yaml" && ext[1:] != "yml") {
			return errors.Wrapf(ErrUnsupportedConfigType, "%s", ext)
		}

		data, err := os.ReadFile(configFile)
		if err != nil {
			return errors.Wrapf(err, "Read config failed: %s", configFile)
		}

		var config map[string]interface{}
		err = yaml.Unmarshal(data, &config)
		if err != nil {
			return &os.PathError{Op: "parse YAML", Path: configFile, Err: err}
		}

		flattenAndMergeMap("", config, newConfig)
	}
	// not allow all config files missing, return error for this case
	if notExistsNum == len(configFiles) {
		return errors.Wrapf(ErrAllConfigFilesNotExist, "files: %v", configFiles)
	}

	return fs.update(newConfig)
}

// update souce config
// make sure only update changes configs
func (fs *FileSource) update(configs map[string]string) error {
	// make sure config not change when fire event
	fs.updateMu.Lock()
	defer fs.updateMu.Unlock()

	fs.RLock()
	manager := fs.manager
	fs.RUnlock()
	var events []*Event
	err := publishSourceSnapshot(manager, fs.GetSourceName(), configs, func() error {
		fs.Lock()
		defer fs.Unlock()
		var err error
		events, err = PopulateEvents(fs.GetSourceName(), fs.configs, configs)
		if err != nil {
			return err
		}
		fs.configs = configs
		return nil
	})
	if err != nil {
		mlog.Warn(context.TODO(), "generating event error", mlog.Err(err))
		return err
	}
	// Cache eviction and callbacks may read configuration; keep them outside
	// both the source lock and the manager snapshot publication section.
	if manager != nil {
		manager.EvictCacheValueByFormat(lo.Map(events, func(event *Event, _ int) string { return event.Key })...)
	}

	fs.configRefresher.fireEvents(events...)
	return nil
}
