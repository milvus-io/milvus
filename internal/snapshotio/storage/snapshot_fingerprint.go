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

package storage

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"hash"
	"reflect"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	snapshotFingerprintVersionV1 = "milvus-snapshot-fingerprint-v1"
	snapshotFingerprintVersionV2 = "milvus-snapshot-fingerprint-v2"
	snapshotFingerprintV2Prefix  = "v2:"
)

// SnapshotFingerprint returns a versioned content fingerprint for the snapshot
// state consumed by restore. Snapshots carrying non-empty SegmentDescription.Stats
// emit "v2:"-prefixed digests covering Stats; snapshots without Stats emit the
// bare v1 digest so DataCoord rollbacks keep verifying in-flight legacy restores
// while still stripping any unverified Stats on reload.
func SnapshotFingerprint(snapshot *SnapshotData) (string, error) {
	if snapshot != nil && !snapshotHasSegmentStats(snapshot) {
		return LegacySnapshotFingerprint(snapshot)
	}
	digest, err := computeSnapshotFingerprint(snapshot, snapshotFingerprintVersionV2, true)
	if err != nil {
		return "", err
	}
	return snapshotFingerprintV2Prefix + digest, nil
}

func snapshotHasSegmentStats(snapshot *SnapshotData) bool {
	for _, seg := range snapshot.Segments {
		if HasNonEmptySegmentStats(seg.GetStats()) {
			return true
		}
	}
	return false
}

// LegacySnapshotFingerprint returns the pre-Stats v1 fingerprint format (bare
// hex excluding SegmentDescription.Stats), used to verify in-flight jobs
// persisted before v2 fingerprints were introduced.
func LegacySnapshotFingerprint(snapshot *SnapshotData) (string, error) {
	return computeSnapshotFingerprint(snapshot, snapshotFingerprintVersionV1, false)
}

// IsLegacySnapshotFingerprint reports whether fingerprint is a non-empty v1
// digest persisted before v2 fingerprints were introduced.
func IsLegacySnapshotFingerprint(fingerprint string) bool {
	return fingerprint != "" && !strings.HasPrefix(fingerprint, snapshotFingerprintV2Prefix)
}

// StripSegmentStats returns a shallow copy of snapshot with SegmentDescription.Stats
// cleared on every segment, without mutating the caller's snapshot or segment
// descriptors. Used when consuming a snapshot verified only by a legacy v1
// fingerprint so unverified Stats cannot enter restore registration.
func StripSegmentStats(snapshot *SnapshotData) *SnapshotData {
	if snapshot == nil {
		return nil
	}
	hasStats := false
	for _, seg := range snapshot.Segments {
		if seg.GetStats() != nil {
			hasStats = true
			break
		}
	}
	if !hasStats {
		return snapshot
	}
	copied := *snapshot
	copied.Segments = make([]*datapb.SegmentDescription, len(snapshot.Segments))
	for i, seg := range snapshot.Segments {
		if seg == nil || seg.GetStats() == nil {
			copied.Segments[i] = seg
			continue
		}
		cloned := proto.Clone(seg).(*datapb.SegmentDescription)
		cloned.Stats = nil
		copied.Segments[i] = cloned
	}
	return &copied
}

// VerifySnapshotFingerprint checks snapshot against a persisted fingerprint,
// validating "v2:"-prefixed digests with Stats included and bare hex digests
// with legacy v1 hashing for in-flight rolling-upgrade compatibility.
func VerifySnapshotFingerprint(snapshot *SnapshotData, expected string) (bool, error) {
	if expected == "" {
		return true, nil
	}
	if strings.HasPrefix(expected, snapshotFingerprintV2Prefix) {
		actual, err := computeSnapshotFingerprint(snapshot, snapshotFingerprintVersionV2, true)
		if err != nil {
			return false, err
		}
		return snapshotFingerprintV2Prefix+actual == expected, nil
	}
	actual, err := LegacySnapshotFingerprint(snapshot)
	if err != nil {
		return false, err
	}
	return actual == expected, nil
}

func computeSnapshotFingerprint(snapshot *SnapshotData, version string, includeStats bool) (string, error) {
	if snapshot == nil {
		return "", merr.WrapErrDataIntegrityMsg("snapshot cannot be nil")
	}
	if snapshot.SnapshotInfo == nil {
		return "", merr.WrapErrDataIntegrityMsg("snapshot info cannot be nil")
	}
	if snapshot.Collection == nil {
		return "", merr.WrapErrDataIntegrityMsg("snapshot collection cannot be nil")
	}

	hasher := sha256.New()
	writeFingerprintBytes(hasher, []byte(version))
	writeFingerprintUint64(hasher, uint64(snapshot.Layout))
	fingerprintInfo := proto.Clone(snapshot.SnapshotInfo).(*datapb.SnapshotInfo)
	// Pins protect source objects inside one cluster. They do not change the
	// snapshot content consumed by restore and may change while an export runs.
	fingerprintInfo.PinIds = nil
	fingerprintInfo.PinExpireAtMs = nil
	clearSnapshotCatalogFields(fingerprintInfo)
	if err := writeFingerprintProto(hasher, fingerprintInfo); err != nil {
		return "", merr.Wrap(err, "failed to fingerprint snapshot info")
	}
	if err := writeFingerprintProto(hasher, snapshot.Collection); err != nil {
		return "", merr.Wrap(err, "failed to fingerprint collection")
	}

	manifestPaths := append([]string(nil), snapshot.ManifestPaths...)
	for i := range manifestPaths {
		manifestPaths[i] = NormalizeSnapshotObjectPath(manifestPaths[i])
	}
	slices.Sort(manifestPaths)
	for _, manifestPath := range manifestPaths {
		writeFingerprintBytes(hasher, []byte(manifestPath))
	}

	segmentIDs := append([]int64(nil), snapshot.SegmentIDs...)
	slices.Sort(segmentIDs)
	for _, segmentID := range segmentIDs {
		writeFingerprintUint64(hasher, uint64(segmentID))
	}
	buildIDs := append([]int64(nil), snapshot.BuildIDs...)
	slices.Sort(buildIDs)
	for _, buildID := range buildIDs {
		writeFingerprintUint64(hasher, uint64(buildID))
	}

	segments := snapshot.Segments
	if !includeStats {
		segments = StripSegmentStats(snapshot).Segments
	}

	if err := writeFingerprintProtoSet(hasher, segments); err != nil {
		return "", merr.Wrap(err, "failed to fingerprint snapshot segments")
	}
	if err := writeFingerprintProtoSet(hasher, snapshot.Indexes); err != nil {
		return "", merr.Wrap(err, "failed to fingerprint snapshot indexes")
	}
	return hex.EncodeToString(hasher.Sum(nil)), nil
}

// Catalog transitions do not change the immutable content read by restore.
func clearSnapshotCatalogFields(info *datapb.SnapshotInfo) {
	info.StorageMode = datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage
	info.MetakvPayloadBytes = 0
	info.S3Materialized = false
}

func writeFingerprintProtoSet[T proto.Message](hasher hash.Hash, messages []T) error {
	encoded := make([][]byte, 0, len(messages))
	for index, message := range messages {
		value := reflect.ValueOf(message)
		if !value.IsValid() || (value.Kind() == reflect.Ptr && value.IsNil()) {
			return merr.WrapErrDataIntegrityMsg("snapshot proto entry at index %d cannot be nil", index)
		}
		data, err := proto.MarshalOptions{Deterministic: true}.Marshal(message)
		if err != nil {
			return err
		}
		encoded = append(encoded, data)
	}
	slices.SortFunc(encoded, bytes.Compare)
	for _, data := range encoded {
		writeFingerprintBytes(hasher, data)
	}
	return nil
}

func writeFingerprintProto(hasher hash.Hash, message proto.Message) error {
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(message)
	if err != nil {
		return err
	}
	writeFingerprintBytes(hasher, data)
	return nil
}

func writeFingerprintBytes(hasher hash.Hash, data []byte) {
	writeFingerprintUint64(hasher, uint64(len(data)))
	_, _ = hasher.Write(data)
}

func writeFingerprintUint64(hasher hash.Hash, value uint64) {
	var encoded [8]byte
	binary.BigEndian.PutUint64(encoded[:], value)
	_, _ = hasher.Write(encoded[:])
}
