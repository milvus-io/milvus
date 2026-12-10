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

package importutilv2

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func TestSnapshotPartitionMappingOptions(t *testing.T) {
	base := Options{{Key: BackupFlag, Value: "true"}, {Key: SourceType, Value: SourceTypeSnapshot}}
	mapping, err := GetPartitionMapping(base)
	assert.NoError(t, err)
	assert.Nil(t, mapping)
	assert.Empty(t, PartitionMappingTargets(mapping))
	for _, value := range []string{"", "null", "[]", "{}", `{"":"X"}`, `{"A":""}`, `{"A":null}`, `{"A":1}`, `{"A":{}}`, `{"A":"X","A":"Y"}`, `{"A":"X"`, `{"A":"X",}`, `{"A":"X"} {}`, strings.Repeat("x", 65537)} {
		t.Run(value[:min(len(value), 40)], func(t *testing.T) {
			_, err := GetPartitionMapping(append(base, &commonpb.KeyValuePair{Key: PartitionMapping, Value: value}))
			assert.ErrorIs(t, err, merr.ErrImportFailed)
		})
	}
	option := &commonpb.KeyValuePair{Key: PartitionMapping, Value: `{"B":"Y","A":"X","C":"Y"}`}
	mapping, err = GetPartitionMapping(append(base, option))
	assert.NoError(t, err)
	assert.Equal(t, map[string]string{"A": "X", "B": "Y", "C": "Y"}, mapping)
	assert.Equal(t, []string{"X", "Y"}, PartitionMappingTargets(mapping))
	assert.NoError(t, ValidateImportSourceRequest(append(base, option)))
	assert.Error(t, ValidateImportSourceRequest(append(base, option, option)))
	assert.Error(t, ValidateImportSourceRequest(Options{option}))
}

func TestSnapshotExternalSourceOptions(t *testing.T) {
	base := Options{{Key: BackupFlag, Value: "true"}, {Key: SourceType, Value: SourceTypeSnapshot}}
	spec := &commonpb.KeyValuePair{Key: ExternalSpec, Value: `{"extfs":{"access_key_id":"reader","access_key_value":"secret"}}`}
	assert.NoError(t, ValidateImportSourceRequest(append(base, spec)))
	assert.ErrorIs(t, ValidateImportSourceOptions(append(base, nil)), merr.ErrImportFailed)
	assert.ErrorIs(t, ValidateImportSourceRequest(append(base, nil)), merr.ErrImportFailed)
	assert.Error(t, ValidateImportSourceOptions(Options{{Key: SnapshotSourceURI, Value: "s3://source/key"}}))
	for _, options := range []Options{
		{spec},
		{{Key: BackupFlag, Value: "true"}, spec},
		append(base, &commonpb.KeyValuePair{Key: ExternalSpec}),
		append(base, &commonpb.KeyValuePair{Key: ExternalSpec, Value: strings.Repeat("x", 64*1024+1)}),
		append(base, spec, spec),
		append(base, &commonpb.KeyValuePair{Key: SnapshotSourceURI, Value: "s3://source/key"}),
		append(base, &commonpb.KeyValuePair{Key: SnapshotLayout, Value: "referenced"}),
	} {
		assert.Error(t, ValidateImportSourceRequest(options))
	}
	internal := append(base, spec, &commonpb.KeyValuePair{Key: SnapshotSourceURI, Value: "s3://source/key"})
	assert.NoError(t, ValidateImportSourceOptions(internal))
	assert.NoError(t, ValidateImportSourceOptions(append(base, &commonpb.KeyValuePair{Key: SnapshotSourceURI, Value: "s3://source/key"})))
	assert.Error(t, ValidateImportSourceOptions(Options{{Key: BackupFlag, Value: "true"}, {Key: StorageVersion, Value: "invalid"}}))
	assert.Error(t, ValidateImportSourceRequest(internal))
	redacted := RedactOptions(append(internal, nil, &commonpb.KeyValuePair{Key: EZK, Value: "key-secret"}))
	assert.NotContains(t, fmt.Sprint(redacted), "secret")
	assert.Contains(t, spec.Value, "secret", "redaction must not change live options")
}

func TestOrdinarySourceStorageOptions(t *testing.T) {
	options := externalStorageOptions()
	config, err := GetSourceStorageConfig(options)
	assert.NoError(t, err)
	assert.NotNil(t, config)
	for _, incompatible := range (Options{
		{Key: BackupFlag, Value: "true"},
		{Key: L0Import, Value: "true"},
		{Key: SourceType, Value: SourceTypeSnapshot},
		{Key: ExternalSpec, Value: `{}`},
		{Key: SnapshotSourceURI, Value: "s3://source/key"},
		{Key: SnapshotLayout, Value: "referenced"},
		{Key: PartitionMapping, Value: `{"A":"B"}`},
		{Key: SnapshotPChannelEndTs, Value: `{}`},
	}) {
		_, err := GetSourceStorageConfig(append(externalStorageOptions(), incompatible))
		assert.ErrorContains(t, err, "ordinary file imports")
	}
	_, err = GetSourceStorageConfig(append(options, options[0]))
	assert.Error(t, err)
	_, err = GetSourceStorageConfig(append(options, nil))
	assert.Error(t, err)
	redacted := RedactOptions(append(options, &commonpb.KeyValuePair{Key: "timeout", Value: "1h"}))
	for _, option := range redacted {
		if option.Key == "timeout" {
			assert.Equal(t, "1h", option.Value)
		} else {
			assert.Equal(t, "<redacted>", option.Value)
		}
	}
	assert.Equal(t, "external-secret-key", options[4].Value)
}

func TestOption_GetTimeout(t *testing.T) {
	const delta = 3 * time.Second

	options := []*commonpb.KeyValuePair{{Key: Timeout, Value: "300s"}}
	ts, err := GetTimeoutTs(options)
	assert.NoError(t, err)
	pt := tsoutil.PhysicalTime(ts)
	assert.WithinDuration(t, time.Now().Add(300*time.Second), pt, delta)

	options = []*commonpb.KeyValuePair{{Key: Timeout, Value: "1.5h"}}
	ts, err = GetTimeoutTs(options)
	assert.NoError(t, err)
	pt = tsoutil.PhysicalTime(ts)
	assert.WithinDuration(t, time.Now().Add(90*time.Minute), pt, delta)

	options = []*commonpb.KeyValuePair{{Key: Timeout, Value: "1h45m"}}
	ts, err = GetTimeoutTs(options)
	assert.NoError(t, err)
	pt = tsoutil.PhysicalTime(ts)
	assert.WithinDuration(t, time.Now().Add(105*time.Minute), pt, delta)

	options = []*commonpb.KeyValuePair{{Key: Timeout, Value: "invalidTime"}}
	_, err = GetTimeoutTs(options)
	assert.Error(t, err)
}

func TestOption_ParseTimeRange(t *testing.T) {
	s, e, err := ParseTimeRange(nil)
	assert.NoError(t, err)
	assert.Equal(t, uint64(0), s)
	assert.Equal(t, uint64(math.MaxUint64), e)

	startTs := tsoutil.ComposeTSByTime(time.Now())
	options := []*commonpb.KeyValuePair{{Key: StartTs, Value: fmt.Sprintf("%d", startTs)}}
	s, e, err = ParseTimeRange(options)
	assert.NoError(t, err)
	assert.Equal(t, startTs, s)
	assert.Equal(t, uint64(math.MaxUint64), e)

	endTs := tsoutil.ComposeTSByTime(time.Now())
	options = []*commonpb.KeyValuePair{{Key: EndTs, Value: fmt.Sprintf("%d", endTs)}}
	s, e, err = ParseTimeRange(options)
	assert.NoError(t, err)
	assert.Equal(t, uint64(0), s)
	assert.Equal(t, endTs, e)

	options = []*commonpb.KeyValuePair{{Key: EndTs, Value: "&%#$%^&%^&$%^&&"}}
	_, _, err = ParseTimeRange(options)
	assert.ErrorIs(t, err, merr.ErrImportFailed)

	physicalTs := time.Now().UnixMilli()
	options = []*commonpb.KeyValuePair{{Key: EndTs, Value: fmt.Sprintf("%d", physicalTs)}}
	_, _, err = ParseTimeRange(options)
	assert.ErrorIs(t, err, merr.ErrImportFailed)

	options = []*commonpb.KeyValuePair{{Key: StartTs, Value: "0"}}
	_, _, err = ParseTimeRange(options)
	assert.ErrorIs(t, err, merr.ErrImportFailed)
}

func TestOption_SkipDiskQuotaCheck(t *testing.T) {
	// Neither backup nor l0_import, should return false
	options := []*commonpb.KeyValuePair{}
	assert.False(t, SkipDiskQuotaCheck(options))

	// backup = true, skip_disk_quota_check = true
	options = []*commonpb.KeyValuePair{
		{Key: BackupFlag, Value: "true"},
		{Key: SkipDQC, Value: "true"},
	}
	assert.True(t, SkipDiskQuotaCheck(options))

	// backup = true, skip_disk_quota_check = false
	options = []*commonpb.KeyValuePair{
		{Key: BackupFlag, Value: "true"},
		{Key: SkipDQC, Value: "false"},
	}
	assert.False(t, SkipDiskQuotaCheck(options))

	// l0_import = true, skip_disk_quota_check = true
	options = []*commonpb.KeyValuePair{
		{Key: L0Import, Value: "true"},
		{Key: SkipDQC, Value: "true"},
	}
	assert.True(t, SkipDiskQuotaCheck(options))

	// l0_import = true, skip_disk_quota_check = false
	options = []*commonpb.KeyValuePair{
		{Key: L0Import, Value: "true"},
		{Key: SkipDQC, Value: "false"},
	}
	assert.False(t, SkipDiskQuotaCheck(options))

	// backup = false, l0_import = true, skip_disk_quota_check = true
	options = []*commonpb.KeyValuePair{
		{Key: BackupFlag, Value: "false"},
		{Key: L0Import, Value: "true"},
		{Key: SkipDQC, Value: "true"},
	}
	assert.True(t, SkipDiskQuotaCheck(options))

	// backup = true, l0_import = false, skip_disk_quota_check = true
	options = []*commonpb.KeyValuePair{
		{Key: BackupFlag, Value: "true"},
		{Key: L0Import, Value: "false"},
		{Key: SkipDQC, Value: "true"},
	}
	assert.True(t, SkipDiskQuotaCheck(options))

	// backup = false, l0_import = false, skip_disk_quota_check = true
	options = []*commonpb.KeyValuePair{
		{Key: BackupFlag, Value: "false"},
		{Key: L0Import, Value: "false"},
		{Key: SkipDQC, Value: "true"},
	}
	assert.False(t, SkipDiskQuotaCheck(options))

	// backup = true, l0_import = true, skip_disk_quota_check = true
	options = []*commonpb.KeyValuePair{
		{Key: BackupFlag, Value: "true"},
		{Key: L0Import, Value: "true"},
		{Key: SkipDQC, Value: "true"},
	}
	assert.True(t, SkipDiskQuotaCheck(options))
}

func TestOption_GetCSVSep(t *testing.T) {
	options := []*commonpb.KeyValuePair{}
	r, err := GetCSVSep(options)
	assert.NoError(t, err)
	assert.Equal(t, ',', r)

	options = []*commonpb.KeyValuePair{
		{Key: CSVSep, Value: "|"},
	}
	r, err = GetCSVSep(options)
	assert.NoError(t, err)
	assert.Equal(t, '|', r)

	unsupportedSep := []rune{0, '\n', '\r', '"', 0xFFFD}
	for _, sep := range unsupportedSep {
		options = []*commonpb.KeyValuePair{
			{Key: CSVSep, Value: string(sep)},
		}
		_, err = GetCSVSep(options)
		assert.Error(t, err)
	}
}

func TestOption_GetLanceVersion(t *testing.T) {
	_, err := GetLanceVersion(Options{})
	assert.ErrorIs(t, err, merr.ErrImportFailed)
	_, err = GetLanceVersion(Options{{Key: LanceVersion, Value: ""}})
	assert.ErrorIs(t, err, merr.ErrImportFailed)
	for _, bad := range []string{"0", "abc", "-1", "1.5", "9223372036854775808"} {
		_, err = GetLanceVersion(Options{{Key: LanceVersion, Value: bad}})
		assert.ErrorIs(t, err, merr.ErrImportFailed, bad)
	}
	v, err := GetLanceVersion(Options{{Key: LanceVersion, Value: "3"}})
	assert.NoError(t, err)
	assert.Equal(t, uint64(3), v)
}

func TestValidateLanceImportFiles(t *testing.T) {
	files := func(paths ...string) []*internalpb.ImportFile {
		out := make([]*internalpb.ImportFile, 0, len(paths))
		for _, p := range paths {
			out = append(out, &internalpb.ImportFile{Paths: []string{p}})
		}
		return out
	}
	for _, ok := range [][]*internalpb.ImportFile{
		nil,
		files("data/ds.lance"),
		files("data/ds.lance/"),
		files("a.parquet", "b.parquet", "c.json"),
	} {
		assert.NoError(t, ValidateLanceImportFiles(ok))
	}
	for _, bad := range [][]*internalpb.ImportFile{
		files("a.lance", "b.lance"),
		files("a.parquet", "b.lance/"),
	} {
		assert.ErrorIs(t, ValidateLanceImportFiles(bad), merr.ErrImportFailed)
	}
	// A file of an unknown type is reported as such.
	assert.Error(t, ValidateLanceImportFiles(files("a.parquet", "b.unknown")))
}

func TestOption_GetCSVNullKey(t *testing.T) {
	options := []*commonpb.KeyValuePair{}
	nullKey, err := GetCSVNullKey(options)
	assert.NoError(t, err)
	assert.Equal(t, "", nullKey)

	options = []*commonpb.KeyValuePair{
		{Key: CSVNullKey, Value: "ABC"},
	}
	nullKey, err = GetCSVNullKey(options)
	assert.NoError(t, err)
	assert.Equal(t, "ABC", nullKey)
}

func TestOption_GetStorageVersion(t *testing.T) {
	// Test case 1: No storage_version option set, should return StorageV1 by default
	options := []*commonpb.KeyValuePair{}
	version, err := GetStorageVersion(options)
	assert.NoError(t, err)
	assert.Equal(t, int64(0), version) // StorageV1 = 0

	// Test case 2: storage_version set to "2", should return StorageV2
	options = []*commonpb.KeyValuePair{
		{Key: StorageVersion, Value: "2"},
	}
	version, err = GetStorageVersion(options)
	assert.NoError(t, err)
	assert.Equal(t, int64(2), version) // StorageV2 = 2
}

func TestOption_ValidateImportSourceOptions(t *testing.T) {
	valid := Options{
		{Key: BackupFlag, Value: "true"},
		{Key: SourceType, Value: SourceTypeSnapshot},
	}
	assert.NoError(t, ValidateImportSourceOptions(valid))
	assert.True(t, IsSnapshotSource(valid))
	// Public requests cannot silently turn a former partition selection into
	// a whole-snapshot import. Persisted tasks already have their file scope.
	oldOptions := append(append(Options(nil), valid...), &commonpb.KeyValuePair{Key: "source_partition_name", Value: "p1"})
	assert.ErrorIs(t, ValidateImportSourceRequest(oldOptions), merr.ErrImportFailed)
	assert.NoError(t, ValidateImportSourceOptions(oldOptions))
	assert.NoError(t, ValidateImportSourceOptions(Options{
		{Key: BackupFlag, Value: "true"},
		{Key: SourceType, Value: SourceTypeSnapshot},
		{Key: EZK, Value: "encoded-key"},
	}))
	assert.NoError(t, ValidateImportSourceOptions(Options{
		{Key: BackupFlag, Value: "true"},
		{Key: StorageVersion, Value: "2"},
	}))

	tests := []struct {
		name    string
		options Options
		err     error
	}{
		{
			name: "legacy StorageV3 backup source",
			options: Options{
				{Key: BackupFlag, Value: "true"},
				{Key: StorageVersion, Value: "3"},
			},
			err: merr.ErrImportFailed,
		},
		{
			name: "unknown source type",
			options: Options{
				{Key: BackupFlag, Value: "true"},
				{Key: SourceType, Value: "directory"},
			},
			err: merr.ErrImportFailed,
		},
		{
			name: "duplicate contract option",
			options: Options{
				{Key: BackupFlag, Value: "true"},
				{Key: SourceType, Value: SourceTypeSnapshot},
				{Key: SourceType, Value: "directory"},
			},
			err: merr.ErrImportFailed,
		},
		{
			name: "snapshot source without backup",
			options: Options{
				{Key: SourceType, Value: SourceTypeSnapshot},
			},
			err: merr.ErrImportFailed,
		},
		{
			name: "snapshot source with l0 import",
			options: Options{
				{Key: BackupFlag, Value: "true"},
				{Key: SourceType, Value: SourceTypeSnapshot},
				{Key: L0Import, Value: "true"},
			},
			err: merr.ErrImportFailed,
		},
		{
			name: "snapshot source with storage version",
			options: Options{
				{Key: BackupFlag, Value: "true"},
				{Key: SourceType, Value: SourceTypeSnapshot},
				{Key: StorageVersion, Value: "3"},
			},
			err: merr.ErrImportFailed,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := ValidateImportSourceOptions(test.options)
			assert.ErrorIs(t, err, test.err)
		})
	}
}

func TestSimple(t *testing.T) {
	// Simple test to verify the test environment works
	assert.Equal(t, 1, 1)
	assert.Equal(t, "test", "test")
}

func TestIsAutoCommit(t *testing.T) {
	// default true when key absent
	assert.True(t, IsAutoCommit(nil))
	assert.True(t, IsAutoCommit([]*commonpb.KeyValuePair{}))

	// explicit true
	opts := []*commonpb.KeyValuePair{{Key: AutoCommitKey, Value: "true"}}
	assert.True(t, IsAutoCommit(opts))

	// explicit false
	opts = []*commonpb.KeyValuePair{{Key: AutoCommitKey, Value: "false"}}
	assert.False(t, IsAutoCommit(opts))
}

func TestValidateNoDuplicateKeys(t *testing.T) {
	assert.NoError(t, ValidateNoDuplicateKeys(nil))
	assert.NoError(t, ValidateNoDuplicateKeys(Options{
		{Key: "backup", Value: "true"},
		{Key: "l0_import", Value: "false"},
	}))

	err := ValidateNoDuplicateKeys(Options{
		{Key: "backup", Value: "false"},
		{Key: "backup", Value: "true"},
	})
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.Contains(t, err.Error(), "backup")

	// ParseTimeRange matches keys with strings.EqualFold, so case variants of one
	// target key are duplicates too: accepting them leaves getTimestamp to pick a
	// value by map iteration order.
	err = ValidateNoDuplicateKeys(Options{
		{Key: StartTs, Value: "1"},
		{Key: "START_TS", Value: "2"},
	})
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.Contains(t, err.Error(), "START_TS")

	// U+017F folds to "s" but is unchanged by strings.ToLower, so a ToLower-based
	// dedup would admit this pair while getTimestamp still matches both.
	err = ValidateNoDuplicateKeys(Options{
		{Key: StartTs, Value: "1"},
		{Key: "ſtart_ts", Value: "2"},
	})
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)

	// The start_ts/startTs alias pair differs in length, so EqualFold never
	// matches them against each other and both remain legal in one request.
	assert.NoError(t, ValidateNoDuplicateKeys(Options{
		{Key: StartTs, Value: "1"},
		{Key: StartTs2, Value: "2"},
	}))
}

// Nothing bounds how many options an ImportV2 request carries -- the only ceiling
// is the 256 MiB gRPC body, and 50k keys fit in under 1 MB. This check runs first
// in proxy PreExecute, ahead of even the collection lookup, on the task pool shared
// with insert and delete, and again in datacoord.
//
// Measured under the -N -l build these tests use: linear ~30ms, pairwise ~28s.
//
// The bound is 10s rather than something tight, because this assertion is a
// complexity gate, not a latency budget: the only regression it exists to catch
// costs ~28s, so 10s still fails on it. The coverage job adds -race,
// -covermode=atomic and -coverpkg=./... on top of -N -l (scripts/run_go_codecov.sh)
// and runs with -p PARALLEL on a contended box, which is roughly a 7x multiplier;
// a tight bound would turn that into a flake, and -failfast would abort the whole
// internal run on a failure pointing nowhere near this logic.

func TestValidateNoDuplicateKeys_ScalesLinearly(t *testing.T) {
	const n = 50000
	opts := make(Options, 0, n)
	for i := 0; i < n; i++ {
		opts = append(opts, &commonpb.KeyValuePair{Key: fmt.Sprintf("k%08d", i), Value: "v"})
	}

	start := time.Now()
	assert.NoError(t, ValidateNoDuplicateKeys(opts))
	elapsed := time.Since(start)

	assert.Less(t, elapsed, 10*time.Second,
		"validating %d options took %s -- a pairwise scan is back", n, elapsed)
}

// A secondary restore cuts a snapshot bundle at each source PChannel's flush
// boundary. The public option accepts only PChannel keys; source segments may
// still name a VChannel when the reader resolves their PChannel bound.
func TestSnapshotPChannelEndTsOptions(t *testing.T) {
	base := Options{{Key: BackupFlag, Value: "true"}, {Key: SourceType, Value: SourceTypeSnapshot}}
	now := tsoutil.ComposeTSByTime(time.Now())
	later := tsoutil.ComposeTSByTime(time.Now().Add(time.Second))

	bounds, err := GetSnapshotPChannelEndTs(base)
	assert.NoError(t, err)
	assert.Nil(t, bounds)

	option := &commonpb.KeyValuePair{
		Key:   SnapshotPChannelEndTs,
		Value: fmt.Sprintf(`{"dml_0":"%d","dml_1":"%d"}`, now, later),
	}
	bounds, err = GetSnapshotPChannelEndTs(append(base, option))
	assert.NoError(t, err)
	assert.Equal(t, map[string]uint64{"dml_0": now, "dml_1": later}, bounds)

	end, ok := SnapshotPChannelEnd(bounds, "dml_1_4600v0")
	assert.True(t, ok)
	assert.Equal(t, later, end)
	_, ok = SnapshotPChannelEnd(bounds, "dml_9_4600v0")
	assert.False(t, ok)
	_, ok = SnapshotPChannelEnd(nil, "dml_0_4600v0")
	assert.False(t, ok)

	// A padded key is trimmed before validation, so it still reaches the
	// source channel it names instead of becoming an unreachable map entry.
	padded := &commonpb.KeyValuePair{Key: SnapshotPChannelEndTs, Value: fmt.Sprintf(`{" dml_1 ":"%d"}`, later)}
	bounds, err = GetSnapshotPChannelEndTs(append(base, padded))
	assert.NoError(t, err)
	end, ok = SnapshotPChannelEnd(bounds, "dml_1_4600v0")
	assert.True(t, ok)
	assert.Equal(t, later, end)

	for _, value := range []string{
		"", "null", "[]", "{}",
		fmt.Sprintf(`{"":"%d"}`, now),
		fmt.Sprintf(`{"dml_0_4600v0":"%d"}`, now),
		fmt.Sprintf(`{"dml_0":"%d","dml_0_4600v0":"%d"}`, now, later),
		fmt.Sprintf(`{"dml_0":"%d"," dml_0":"%d"}`, now, later),
		fmt.Sprintf(`{"dml_0":%d}`, now),
		fmt.Sprintf(`{"dml_0":"%d"} {}`, now),
		`{"dml_0":"not-a-timestamp"}`,
		`{"dml_0":"1"}`,
		fmt.Sprintf(`{"dml_0":"%d","dml_0":"%d"}`, now, now),
		strings.Repeat("x", 65537),
	} {
		t.Run(value[:min(len(value), 40)], func(t *testing.T) {
			_, err := GetSnapshotPChannelEndTs(append(base, &commonpb.KeyValuePair{Key: SnapshotPChannelEndTs, Value: value}))
			assert.ErrorIs(t, err, merr.ErrImportFailed)
			assert.Error(t, ValidateImportSourceRequest(append(base, &commonpb.KeyValuePair{Key: SnapshotPChannelEndTs, Value: value})))
		})
	}

	// The bounds belong to a snapshot source and to exactly one option.
	assert.NoError(t, ValidateImportSourceRequest(append(base, option)))
	assert.Error(t, ValidateImportSourceRequest(Options{option}))
	assert.Error(t, ValidateImportSourceRequest(append(base, option, option)))
}
