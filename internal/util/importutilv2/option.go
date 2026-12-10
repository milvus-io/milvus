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
	"encoding/json"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	storage "github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/importutilv2/lance"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

const (
	// Timeout specifies the timeout duration for import, such as "300s", "1.5h" or "1h45m".
	Timeout = "timeout"

	// SkipDQC indicates whether to bypass the disk quota check, default to false.
	SkipDQC = "skip_disk_quota_check"

	// CSVSep specifies the delimiter used for importing CSV files.
	CSVSep = "sep"

	// CSVNullKey specifies the null key used when importing CSV files.
	CSVNullKey = "nullkey"

	// LanceVersion specifies the fixed Lance dataset version (snapshot) to import.
	// Lance versions are 1-based; the option is required and has no "latest" default.
	LanceVersion = "lance_version"
)

// AutoCommitKey is the option key for enabling/disabling auto-commit of import jobs.
const AutoCommitKey = "auto_commit"

// Options for backup-restore mode.
const (
	// BackupFlag indicates whether the import is in backup-restore mode, default to false.
	BackupFlag = "backup"

	// SourceType selects a metadata source contract for backup import.
	SourceType = "source_type"

	// SourceTypeSnapshot makes ImportFile.paths[0] an exact snapshot metadata path.
	SourceTypeSnapshot = "snapshot"

	// PartitionMapping maps every source snapshot partition name to an existing
	// target partition name. It does not select or omit source data.
	PartitionMapping = "partition_mapping"

	// ExternalSpec supplies request-scoped source credentials for snapshot import.
	ExternalSpec = "external_spec"

	// SnapshotSourceURI is coordinator-owned: expanded manifests contain object
	// keys, so retries need the original storage identity without rereading metadata.
	SnapshotSourceURI = "_snapshot_source_uri"
	// SnapshotLayout freezes the path boundary for both worker phases.
	SnapshotLayout = "_snapshot_layout"

	// SnapshotPChannelEndTs is the per-PChannel end bound of a snapshot import: a
	// JSON object of source PChannel to hybrid timestamp. A snapshot bundle is
	// frozen after the source's flush, so it can hold rows past the position the
	// restore anchored replication at; naming each PChannel's bound here lets the
	// import drop that channel's tail instead of importing rows the CDC will
	// replay a second time. A single EndTs cannot express this: the PChannels are
	// flushed at their own positions.
	//
	// This is a client-supplied option, unlike the coordinator-owned keys above:
	// only a replay that saw the source's FlushAll response knows these bounds.
	SnapshotPChannelEndTs = "snapshot_pch_end_ts"

	// L0Import indicates whether to import l0 segments only.
	L0Import = "l0_import"

	// StorageVersion indicates the storage version to use for import.
	// Type: int64
	// storage v2: 2
	// storage v1: others or not set
	StorageVersion = "storage_version"

	// StartTs StartTs2 EndTs EndTs2 are used to filter data during backup-restore import.
	StartTs  = "start_ts"
	StartTs2 = "startTs"
	EndTs    = "end_ts"
	EndTs2   = "endTs"

	// EZK is the base64-encoded encryption zone key for reading encrypted backup data.
	EZK = "ezk"
)

type Options []*commonpb.KeyValuePair

// foldMatchedKeys are the only option keys any reader on the import path matches
// case-insensitively: ParseTimeRange's getTimestamp compares against exactly these
// (option.go's getTimestamp is the sole strings.EqualFold on the path). Every other
// reader matches byte-exactly, so two keys differing only in case are distinct to
// them and need no dedup.
var foldMatchedKeys = []string{StartTs, StartTs2, EndTs, EndTs2}

// ValidateNoDuplicateKeys rejects an option list carrying the same key twice.
//
// Import options are read in two incompatible ways. Every check reads them as a
// repeated KV list via funcutil.GetAttrByKeyFromRepeatedKV, which returns the
// FIRST match, while the broadcast body folds them into a map via
// funcutil.KeyValuePair2Map, where the LAST value wins. A duplicate key
// therefore lets a request be validated under one value and executed under
// another: options=[{backup,false},{backup,true}] passes as an ordinary import,
// skipping the ImportBinlog privilege check, then runs as a binlog import.
//
// Keys are compared with strings.EqualFold, not byte equality, because
// ParseTimeRange matches its keys that way (see getTimestamp, the only
// fold-matching reader on the import path). Under byte equality
// [{start_ts,A},{START_TS,B}] would pass here and then resolve to A or B
// depending on map iteration order, so a restore would filter different files
// by different time windows. strings.ToLower is not a substitute:
// EqualFold("ſtart_ts", "start_ts") is true while ToLower leaves U+017F alone.
//
// Call this before any option is read.
func ValidateNoDuplicateKeys(options Options) error {
	seen := make(map[string]struct{}, len(options))
	// Which fold-matched key each request key has already claimed. Comparing every
	// pair would also be correct but quadratic, and nothing bounds how many options
	// a request may carry: the only ceiling is the 256 MiB gRPC body, and 20k keys
	// fit in 352 KB. Scanning the fixed foldMatchedKeys per option keeps it linear.
	claimed := make(map[string]string, len(foldMatchedKeys))
	for _, kv := range options {
		key := kv.GetKey()
		if _, ok := seen[key]; ok {
			return merr.WrapErrParameterInvalidMsg("duplicate import option key: %s", key)
		}
		seen[key] = struct{}{}
		for _, target := range foldMatchedKeys {
			if !strings.EqualFold(key, target) {
				continue
			}
			if prev, ok := claimed[target]; ok {
				return merr.WrapErrParameterInvalidMsg(
					"duplicate import option key: %s, which matches %s case-insensitively", key, prev)
			}
			claimed[target] = key
		}
	}
	return nil
}

func GetTimeoutTs(options Options) (uint64, error) {
	var timeoutTs uint64 = math.MaxUint64
	timeoutStr, err := funcutil.GetAttrByKeyFromRepeatedKV(Timeout, options)
	if err == nil {
		var dur time.Duration
		dur, err = time.ParseDuration(timeoutStr)
		if err != nil {
			return 0, merr.Wrap(err, "parse timeout failed")
		}
		curTs := tsoutil.ComposeTSByTime(time.Now())
		timeoutTs = tsoutil.AddPhysicalDurationOnTs(curTs, dur)
	}
	return timeoutTs, nil
}

func ParseTimeRange(options Options) (uint64, uint64, error) {
	importOptions := funcutil.KeyValuePair2Map(options)
	getTimestamp := func(defaultValue uint64, targetKeys ...string) (uint64, error) {
		for _, targetKey := range targetKeys {
			for key, value := range importOptions {
				if strings.EqualFold(key, targetKey) {
					ts, err := strconv.ParseUint(value, 10, 64)
					if err != nil {
						return 0, merr.WrapErrImportFailedMsg("parse %s failed, value=%s, err=%s", targetKey, value, err)
					}
					if !tsoutil.IsValidHybridTs(ts) {
						return 0, merr.WrapErrImportFailedMsg("%s is not a valid hybrid timestamp, value=%s", targetKey, value)
					}
					return ts, nil
				}
			}
		}
		return defaultValue, nil
	}
	tsStart, err := getTimestamp(0, StartTs, StartTs2)
	if err != nil {
		return 0, 0, err
	}
	tsEnd, err := getTimestamp(math.MaxUint64, EndTs, EndTs2)
	if err != nil {
		return 0, 0, err
	}
	if tsStart > tsEnd {
		return 0, 0, merr.WrapErrImportFailed(
			fmt.Sprintf("start_ts shouldn't be larger than end_ts, start_ts:%d, end_ts:%d", tsStart, tsEnd))
	}
	return tsStart, tsEnd, nil
}

func IsBackup(options Options) bool {
	isBackup, err := funcutil.GetAttrByKeyFromRepeatedKV(BackupFlag, options)
	if err != nil || strings.ToLower(isBackup) != "true" {
		return false
	}
	return true
}

// IsSnapshotSource reports whether the request uses snapshot metadata as its
// backup source. The option is intentionally opt-in so StorageV1 and StorageV2
// path-based backup imports retain their existing behavior.
func IsSnapshotSource(options Options) bool {
	sourceType, err := funcutil.GetAttrByKeyFromRepeatedKV(SourceType, options)
	return err == nil && strings.EqualFold(strings.TrimSpace(sourceType), SourceTypeSnapshot)
}

// ValidateImportSourceOptions rejects combinations that would make the
// backup/snapshot/L0 source contract ambiguous. Snapshot metadata is the sole
// authority for the source storage version. L0 import remains a separate contract;
// CMEK content is validated later against the source schema and supplied EZK.
// Per-request external source storage options (`storage.*`) are parsed
// independently by GetSourceStorageConfig.
func ValidateImportSourceOptions(options Options) error {
	contractKeys := []string{SourceType, BackupFlag, L0Import, StorageVersion, EZK, ExternalSpec, SnapshotSourceURI, SnapshotLayout, PartitionMapping, SnapshotPChannelEndTs}
	counts := make(map[string]int, len(contractKeys))
	hasSnapshotContractOption := false
	for _, option := range options {
		if option == nil {
			// Attribute lookups below dereference each entry. Reject malformed
			// option lists before they reach those shared helpers.
			return merr.WrapErrImportFailedMsg("import option must not be nil")
		}
		if option.GetKey() == SourceType || option.GetKey() == ExternalSpec || option.GetKey() == SnapshotSourceURI || option.GetKey() == SnapshotLayout || option.GetKey() == PartitionMapping || option.GetKey() == SnapshotPChannelEndTs {
			hasSnapshotContractOption = true
		}
		if lo.Contains(contractKeys, option.GetKey()) {
			counts[option.GetKey()]++
		}
	}
	if hasSnapshotContractOption {
		for _, key := range contractKeys {
			if counts[key] > 1 {
				return merr.WrapErrImportFailedMsg("duplicate snapshot-source option: %s", key)
			}
		}
	}
	if _, err := GetPartitionMapping(options); err != nil {
		return err
	}
	// The bounds are read again per source file; validating here makes every
	// entry point (proxy, coordinator, worker) reject a malformed map once.
	if _, err := GetSnapshotPChannelEndTs(options); err != nil {
		return err
	}

	sourceType, sourceTypeErr := funcutil.GetAttrByKeyFromRepeatedKV(SourceType, options)
	if value, err := funcutil.GetAttrByKeyFromRepeatedKV(ExternalSpec, options); err == nil {
		if !IsSnapshotSource(options) {
			return merr.WrapErrImportFailedMsg("external_spec requires source_type=snapshot")
		}
		if strings.TrimSpace(value) == "" || len(value) > 64*1024 {
			return merr.WrapErrImportFailedMsg("external_spec must be nonempty and at most 64 KiB")
		}
	}
	if _, err := funcutil.GetAttrByKeyFromRepeatedKV(SnapshotSourceURI, options); err == nil && !IsSnapshotSource(options) {
		return merr.WrapErrImportFailedMsg("snapshot source URI requires source_type=snapshot")
	}
	if layout, err := funcutil.GetAttrByKeyFromRepeatedKV(SnapshotLayout, options); err == nil {
		uri, uriErr := funcutil.GetAttrByKeyFromRepeatedKV(SnapshotSourceURI, options)
		if !IsSnapshotSource(options) || uriErr != nil || strings.TrimSpace(uri) == "" || (layout != "referenced" && layout != "self-contained") {
			return merr.WrapErrServiceInternalMsg("invalid snapshot path boundary")
		}
	}
	if sourceTypeErr != nil {
		if IsBackup(options) {
			storageVersion, err := GetStorageVersion(options)
			if err != nil {
				return err
			}
			if storageVersion == storage.StorageV3 {
				return merr.WrapErrImportFailedMsg(
					"StorageV3 backup import requires %s=%s and must not specify %s",
					SourceType,
					SourceTypeSnapshot,
					StorageVersion,
				)
			}
		}
		return nil
	}
	if !strings.EqualFold(strings.TrimSpace(sourceType), SourceTypeSnapshot) {
		return merr.WrapErrImportFailedMsg("unsupported %s: %s", SourceType, sourceType)
	}
	if !IsBackup(options) {
		return merr.WrapErrImportFailedMsg("%s=%s requires %s=true",
			SourceType, SourceTypeSnapshot, BackupFlag)
	}
	if IsL0Import(options) {
		return merr.WrapErrImportFailedMsg("%s=%s does not support %s=true",
			SourceType, SourceTypeSnapshot, L0Import)
	}
	if _, err := funcutil.GetAttrByKeyFromRepeatedKV(StorageVersion, options); err == nil {
		return merr.WrapErrImportFailedMsg("%s must not be specified with %s=%s",
			StorageVersion, SourceType, SourceTypeSnapshot)
	}
	return nil
}

// GetPartitionMapping returns nil when absent. Decode tokens rather than directly
// into a map so duplicate source names cannot silently overwrite a destination.
func GetPartitionMapping(options Options) (map[string]string, error) {
	value, err := funcutil.GetAttrByKeyFromRepeatedKV(PartitionMapping, options)
	if err != nil {
		return nil, nil
	}
	if !IsSnapshotSource(options) {
		return nil, merr.WrapErrImportFailedMsg("partition_mapping requires source_type=snapshot")
	}
	if len(value) > 64*1024 {
		return nil, merr.WrapErrImportFailedMsg("partition_mapping must be at most 64 KiB")
	}
	decoder := json.NewDecoder(strings.NewReader(value))
	start, err := decoder.Token()
	if err != nil || start != json.Delim('{') {
		return nil, merr.WrapErrImportFailedMsg("partition_mapping must be a nonempty JSON object of partition names")
	}
	mapping := make(map[string]string)
	for decoder.More() {
		key, err := decoder.Token()
		if err != nil {
			return nil, merr.WrapErrImportFailedMsg("partition_mapping contains an invalid source name")
		}
		source, ok := key.(string)
		var target string
		if !ok || strings.TrimSpace(source) == "" || decoder.Decode(&target) != nil || strings.TrimSpace(target) == "" {
			return nil, merr.WrapErrImportFailedMsg("partition_mapping requires nonempty source and target names")
		}
		if _, exists := mapping[source]; exists {
			return nil, merr.WrapErrImportFailedMsg("duplicate source partition in partition_mapping: %s", source)
		}
		mapping[source] = target
	}
	end, err := decoder.Token()
	if err != nil || end != json.Delim('}') || len(mapping) == 0 {
		return nil, merr.WrapErrImportFailedMsg("partition_mapping must be a nonempty JSON object")
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, merr.WrapErrImportFailedMsg("partition_mapping contains trailing JSON data")
	}
	return mapping, nil
}

// PartitionMappingTargets defines the stable name order shared by Proxy and
// DataCoord. Explicit many-to-one mappings use one destination ID only.
func PartitionMappingTargets(mapping map[string]string) []string {
	set := make(map[string]struct{}, len(mapping))
	for _, name := range mapping {
		set[name] = struct{}{}
	}
	names := lo.Keys(set)
	sort.Strings(names)
	return names
}

func HasExternalSource(options Options) bool {
	_, err := funcutil.GetAttrByKeyFromRepeatedKV(ExternalSpec, options)
	return err == nil
}

func HasSnapshotPChannelEndTs(options Options) bool {
	_, err := funcutil.GetAttrByKeyFromRepeatedKV(SnapshotPChannelEndTs, options)
	return err == nil
}

// GetSnapshotPChannelEndTs returns the per-PChannel end bounds of a snapshot
// import, or nil when the job cuts every channel at the job's single end_ts.
// Option keys must be PChannels. Source VChannels are normalized to their
// PChannel only when resolving a segment's bound.
func GetSnapshotPChannelEndTs(options Options) (map[string]uint64, error) {
	value, err := funcutil.GetAttrByKeyFromRepeatedKV(SnapshotPChannelEndTs, options)
	if err != nil {
		return nil, nil
	}
	if !IsSnapshotSource(options) {
		return nil, merr.WrapErrImportFailedMsg("%s requires %s=%s",
			SnapshotPChannelEndTs, SourceType, SourceTypeSnapshot)
	}
	if len(value) > 64*1024 {
		return nil, merr.WrapErrImportFailedMsg("%s must be at most 64 KiB", SnapshotPChannelEndTs)
	}

	decoder := json.NewDecoder(strings.NewReader(value))
	start, err := decoder.Token()
	if err != nil || start != json.Delim('{') {
		return nil, merr.WrapErrImportFailedMsg("%s must be a JSON object of PChannel to timestamp", SnapshotPChannelEndTs)
	}
	named := make(map[string]string)
	for decoder.More() {
		key, err := decoder.Token()
		if err != nil {
			return nil, merr.WrapErrImportFailedMsg("%s contains an invalid channel name", SnapshotPChannelEndTs)
		}
		channel, ok := key.(string)
		var raw string
		if !ok || decoder.Decode(&raw) != nil {
			return nil, merr.WrapErrImportFailedMsg("%s requires string timestamps", SnapshotPChannelEndTs)
		}
		if _, exists := named[channel]; exists {
			return nil, merr.WrapErrImportFailedMsg("%s contains duplicate PChannel %s", SnapshotPChannelEndTs, channel)
		}
		named[channel] = raw
	}
	end, err := decoder.Token()
	if err != nil || end != json.Delim('}') {
		return nil, merr.WrapErrImportFailedMsg("%s must be a JSON object of PChannel to timestamp", SnapshotPChannelEndTs)
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, merr.WrapErrImportFailedMsg("%s contains trailing JSON data", SnapshotPChannelEndTs)
	}
	if len(named) == 0 {
		return nil, merr.WrapErrImportFailedMsg("%s must name at least one PChannel", SnapshotPChannelEndTs)
	}

	bounds := make(map[string]uint64, len(named))
	for key, raw := range named {
		// Keys are matched exactly by SnapshotPChannelEnd, so a padded name
		// would become an entry no source channel can reach. Trim before
		// validating, and reject two keys that trim to the same channel instead
		// of letting one silently replace the other.
		channel := strings.TrimSpace(key)
		if channel == "" {
			return nil, merr.WrapErrImportFailedMsg("%s contains an empty PChannel name", SnapshotPChannelEndTs)
		}
		if _, exists := bounds[channel]; exists {
			return nil, merr.WrapErrImportFailedMsg("%s contains duplicate PChannel %s", SnapshotPChannelEndTs, channel)
		}
		if !funcutil.IsPhysicalChannel(channel) {
			return nil, merr.WrapErrImportFailedMsg("%s key %s must be a PChannel, not a VChannel",
				SnapshotPChannelEndTs, channel)
		}
		ts, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			return nil, merr.WrapErrImportFailedMsg("%s: PChannel %s has an unparsable timestamp %q",
				SnapshotPChannelEndTs, channel, raw)
		}
		if !tsoutil.IsValidHybridTs(ts) {
			return nil, merr.WrapErrImportFailedMsg("%s: PChannel %s is not bounded by a valid hybrid timestamp, value=%s",
				SnapshotPChannelEndTs, channel, raw)
		}
		bounds[channel] = ts
	}

	return bounds, nil
}

// SnapshotPChannelEnd resolves one source channel's end bound out of the job's
// per-PChannel bounds. The source channel may be a PChannel or a VChannel; only
// this internal lookup normalizes it. The second result reports whether a bound
// was found.
func SnapshotPChannelEnd(bounds map[string]uint64, channel string) (uint64, bool) {
	if len(bounds) == 0 {
		return 0, false
	}
	ts, ok := bounds[funcutil.ToPhysicalChannel(channel)]
	return ts, ok
}

// ValidateImportSourceRequest additionally rejects internal routing options
// supplied by a public caller. Persisted tasks use ValidateImportSourceOptions.
// Per-request external source storage options (`storage.*`) are validated
// separately via GetSourceStorageConfig.
func ValidateImportSourceRequest(options Options) error {
	// Do not silently broaden a request written for the earlier partition
	// selector. Already-expanded tasks still use ValidateImportSourceOptions
	// and keep their immutable file inventory rather than re-expanding it.
	for _, option := range options {
		// GetKey tolerates nil entries; the common validator rejects them below.
		switch option.GetKey() {
		case "source_partition_name":
			return merr.WrapErrImportFailedMsg("source_partition_name is not supported; snapshot import reads all source partitions")
		case SnapshotSourceURI, SnapshotLayout:
			return merr.WrapErrImportFailedMsg("%s is reserved for internal use", option.GetKey())
		}
	}
	return ValidateImportSourceOptions(options)
}

// RedactOptions returns a logging-only copy; never mutate credentials in live
// task options, which are also used by retries and the second import phase.
func RedactOptions(options Options) Options {
	result := make(Options, 0, len(options))
	for _, option := range options {
		if option == nil {
			continue
		}
		value := option.GetValue()
		if strings.EqualFold(option.GetKey(), ExternalSpec) || strings.EqualFold(option.GetKey(), EZK) ||
			IsSourceStorageOption(option.GetKey()) {
			value = "<redacted>"
		}
		result = append(result, &commonpb.KeyValuePair{Key: option.GetKey(), Value: value})
	}
	return result
}

func IsL0Import(options Options) bool {
	isL0Import, err := funcutil.GetAttrByKeyFromRepeatedKV(L0Import, options)
	if err != nil || strings.ToLower(isL0Import) != "true" {
		return false
	}
	return true
}

func GetStorageVersion(options Options) (int64, error) {
	storageVersion, err := funcutil.GetAttrByKeyFromRepeatedKV(StorageVersion, options)
	if err != nil {
		// not set, use storage v1 by default
		return storage.StorageV1, nil
	}
	version, err := strconv.ParseInt(storageVersion, 10, 64)
	if err != nil {
		return 0, merr.WrapErrImportFailedMsg("parse storage_version failed, value=%s, err=%s", storageVersion, err)
	}
	switch version {
	case storage.StorageV2:
		return storage.StorageV2, nil
	case storage.StorageV3:
		return storage.StorageV3, nil
	case storage.StorageV1:
		fallthrough
	default:
		return storage.StorageV1, nil
	}
}

// SkipDiskQuotaCheck indicates whether the import skips the disk quota check.
// This option should only be enabled during backup restoration.
func SkipDiskQuotaCheck(options Options) bool {
	if !IsBackup(options) && !IsL0Import(options) {
		return false
	}
	skip, err := funcutil.GetAttrByKeyFromRepeatedKV(SkipDQC, options)
	if err != nil || strings.ToLower(skip) != "true" {
		return false
	}
	return true
}

func GetCSVSep(options Options) (rune, error) {
	sep, err := funcutil.GetAttrByKeyFromRepeatedKV(CSVSep, options)
	unsupportedSep := []rune{0, '\n', '\r', '"', 0xFFFD}
	defaultSep := ','
	if err != nil || len(sep) == 0 {
		return defaultSep, nil
	} else if lo.Contains(unsupportedSep, []rune(sep)[0]) {
		return 0, merr.WrapErrImportFailedMsg("unsupported csv separator: %s", sep)
	}
	return []rune(sep)[0], nil
}

func GetLanceVersion(options Options) (uint64, error) {
	v, err := funcutil.GetAttrByKeyFromRepeatedKV(LanceVersion, options)
	if err != nil || len(v) == 0 {
		return 0, merr.WrapErrImportFailedMsg("lance import requires the option %s, the dataset version to read", LanceVersion)
	}
	ver, err := strconv.ParseUint(v, 10, 64)
	if err != nil || ver == 0 || ver > math.MaxInt64 {
		return 0, merr.WrapErrImportFailedMsg("invalid %s '%s': it must be a positive integer", LanceVersion, v)
	}
	return ver, nil
}

// ValidateFileTypeOptions checks the options a file type requires. Proxy calls
// it for every import file, so a bad request fails synchronously instead of
// creating a job that can only fail, and the reader checks it again.
func ValidateFileTypeOptions(fileType FileType, options Options) error {
	if fileType == FileTypeLance {
		_, err := GetLanceVersion(options)
		return err
	}
	return nil
}

// IsLanceUnsplit reports whether files is the one dataset directory of a Lance
// job that DataCoord has not split into import files yet. No task may read it.
func IsLanceUnsplit(files []*internalpb.ImportFile, options Options) bool {
	if len(files) != 1 || files[0].GetLanceSource() != nil || IsBackup(options) || IsL0Import(options) {
		return false
	}
	fileType, err := GetFileType(files[0])
	return err == nil && fileType == FileTypeLance
}

// ValidateLanceImportFiles checks that a job with a Lance dataset imports
// nothing else. lance_version is a job option, so a second dataset in the job
// would be read at the same version number of an unrelated history.
func ValidateLanceImportFiles(files []*internalpb.ImportFile) error {
	if len(files) <= 1 {
		return nil
	}
	for _, file := range files {
		fileType, err := GetFileType(file)
		if err != nil {
			return err
		}
		if fileType == FileTypeLance {
			return merr.WrapErrImportFailedMsg(
				"a job imports exactly one Lance dataset, because lance_version applies to the whole job, "+
					"but the request has %d import files", len(files))
		}
	}
	return nil
}

// LanceExternalSource returns the external bucket a Lance dataset is read
// from, given by the storage.* options, or nil when the dataset is in
// Milvus's storage.
func LanceExternalSource(options Options) (*lance.ExternalSource, error) {
	source, err := GetSourceStorageConfig(options)
	if err != nil || source == nil {
		return nil, err
	}
	return &lance.ExternalSource{
		Endpoint:        source.Endpoint,
		Bucket:          source.Bucket,
		AccessKeyID:     source.AccessKeyID,
		SecretAccessKey: source.SecretAccessKey,
		Region:          source.Region,
		UseSSL:          source.UseSSL,
		UseVirtualHost:  source.UseVirtualHost,
	}, nil
}

func GetCSVNullKey(options Options) (string, error) {
	nullKey, err := funcutil.GetAttrByKeyFromRepeatedKV(CSVNullKey, options)
	defaultNullKey := ""
	if err != nil || len(nullKey) == 0 {
		return defaultNullKey, nil
	}
	return nullKey, nil
}

func GetEZK(options Options) (string, error) {
	ezk, err := funcutil.GetAttrByKeyFromRepeatedKV(EZK, options)
	if err != nil || len(ezk) == 0 {
		return "", nil
	}
	return ezk, nil
}

// IsAutoCommit parses the auto_commit option. Defaults to true if absent.
func IsAutoCommit(options Options) bool {
	val, err := funcutil.GetAttrByKeyFromRepeatedKV(AutoCommitKey, options)
	if err != nil || strings.ToLower(val) != "false" {
		return true
	}
	return false
}
