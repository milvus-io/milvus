// Copyright 2026 Zilliz
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package storagev2

import (
	"encoding/json"
	"fmt"
)

const (
	ManifestDir            = "_metadata"
	ManifestFileNamePrefix = "manifest-"
	ManifestFileNameSuffix = ".avro"
	// ManifestEarliest points to the earliest version (empty), used when writing a new segment.
	ManifestEarliest int64 = 0
)

type ManifestJSON struct {
	ManifestVersion int64  `json:"ver"`
	BasePath        string `json:"base_path"`
	// Size is the byte size of the manifest object of this revision, recorded
	// when the revision was committed, or 0 when unknown. It lets a read skip
	// asking storage for the size and is not part of the revision identity.
	Size int64 `json:"size,omitempty"`
}

func MarshalManifestPath(base string, version int64) string {
	data, _ := json.Marshal(ManifestJSON{ManifestVersion: version, BasePath: base})
	return string(data)
}

// ParseManifestPath unmarshals a manifest descriptor JSON into a ManifestJSON.
func ParseManifestPath(manifestPath string) (ManifestJSON, error) {
	var manifest ManifestJSON
	err := json.Unmarshal([]byte(manifestPath), &manifest)
	return manifest, err
}

// CommittedManifestPath returns the manifest path of a committed revision,
// recording size, the byte size of its manifest object, so later reads can skip
// asking storage for it. Local storage records no size: a local read learns it
// at no cost.
func CommittedManifestPath(basePath string, version, size int64, storageType string) string {
	manifest := ManifestJSON{ManifestVersion: version, BasePath: basePath}
	if size > 0 && storageType != "local" {
		manifest.Size = size
	}
	data, _ := json.Marshal(manifest)
	return string(data)
}

// UnmarshalManifestPath leaves error classification to the consuming boundary.
func UnmarshalManifestPath(descriptor string) (string, int64, error) {
	var value ManifestJSON
	if err := json.Unmarshal([]byte(descriptor), &value); err != nil {
		return "", 0, err
	}
	return value.BasePath, value.ManifestVersion, nil
}

// ManifestObjectPath preserves the literal base key, including repeated separators.
func ManifestObjectPath(base string, version int64) string {
	return fmt.Sprintf("%s/%s/%s%d%s", base, ManifestDir, ManifestFileNamePrefix, version, ManifestFileNameSuffix)
}
