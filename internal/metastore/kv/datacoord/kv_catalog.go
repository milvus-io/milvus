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

package datacoord

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/cockroachdb/errors"
	"golang.org/x/exp/maps"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/metastore/kv/txn"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/segmentutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type Catalog struct {
	MetaKv kv.MetaKv

	paginationSize       int
	ChunkManagerRootPath string
	metaRootpath         string
}

func NewCatalog(MetaKv kv.MetaKv, chunkManagerRootPath string, metaRootpath string) *Catalog {
	return &Catalog{
		MetaKv:               MetaKv,
		paginationSize:       paramtable.Get().MetaStoreCfg.PaginationSize.GetAsInt(),
		ChunkManagerRootPath: chunkManagerRootPath,
		metaRootpath:         metaRootpath,
	}
}

func (kc *Catalog) ListSegments(ctx context.Context, collectionID int64) ([]*datapb.SegmentInfo, error) {
	group, _ := errgroup.WithContext(ctx)
	segments := make([]*datapb.SegmentInfo, 0)
	insertLogs := make(map[typeutil.UniqueID][]*datapb.FieldBinlog, 1)
	deltaLogs := make(map[typeutil.UniqueID][]*datapb.FieldBinlog, 1)
	statsLogs := make(map[typeutil.UniqueID][]*datapb.FieldBinlog, 1)
	bm25Logs := make(map[typeutil.UniqueID][]*datapb.FieldBinlog, 1)

	executeFn := func(binlogType storage.BinlogType, result map[typeutil.UniqueID][]*datapb.FieldBinlog) {
		group.Go(func() error {
			ret, err := kc.listBinlogs(ctx, binlogType, collectionID)
			if err != nil {
				return err
			}

			maps.Copy(result, ret)
			return nil
		})
	}

	// execute list segment meta
	executeFn(storage.InsertBinlog, insertLogs)
	executeFn(storage.DeleteBinlog, deltaLogs)
	executeFn(storage.StatsBinlog, statsLogs)
	executeFn(storage.BM25Binlog, bm25Logs)
	group.Go(func() error {
		ret, err := kc.listSegments(ctx, collectionID)
		if err != nil {
			return err
		}
		segments = append(segments, ret...)
		return nil
	})

	err := group.Wait()
	if err != nil {
		return nil, err
	}

	err = kc.applyBinlogInfo(segments, insertLogs, deltaLogs, statsLogs, bm25Logs)
	if err != nil {
		return nil, err
	}
	return segments, nil
}

func (kc *Catalog) listSegments(ctx context.Context, collectionID int64) ([]*datapb.SegmentInfo, error) {
	segments := make([]*datapb.SegmentInfo, 0)

	applyFn := func(key []byte, value []byte) error {
		// due to SegmentStatslogPathPrefix has the same prefix with SegmentPrefix, so skip it.
		if strings.Contains(string(key), SegmentStatslogPathPrefix) {
			return nil
		}

		// due to StatsTaskPrefix has the same prefix with SegmentPrefix, so skip it.
		// when the WalkWithPrefix is refactored, this patch can be removed.
		if strings.Contains(string(key), StatsTaskPrefix) {
			return nil
		}

		segmentInfo := &datapb.SegmentInfo{}
		err := proto.Unmarshal(value, segmentInfo)
		if err != nil {
			return err
		}

		// Restore full paths for text index logs (compatible with old version).
		// JsonKeyStats.Files intentionally remain relative in SegmentInfo; callers
		// that need full paths should rebuild them with the segment's V2/V3 basePath.
		metautil.BuildTextLogPaths(
			kc.ChunkManagerRootPath,
			segmentInfo.GetCollectionID(),
			segmentInfo.GetPartitionID(),
			segmentInfo.GetID(),
			segmentInfo.GetTextStatsLogs(),
		)
		metautil.ExtractJSONKeyStatsRelativePaths(segmentInfo.GetJsonKeyStats())

		segments = append(segments, segmentInfo)
		return nil
	}

	err := kc.MetaKv.WalkWithPrefix(ctx, buildCollectionPrefix(collectionID), kc.paginationSize, applyFn)
	if err != nil {
		return nil, err
	}

	return segments, nil
}

func (kc *Catalog) parseBinlogKey(key string) (int64, error) {
	// by-dev/meta/datacoord-meta/binlog/454086059555817418/454086059555817543/454329387504816753/1
	// ---------------------------------|collectionID      |partitionID       |segmentID         |fieldID
	keyWordGroup := strings.Split(key, "/")
	if len(keyWordGroup) < 3 {
		// A malformed key read back from the metastore during recovery is corrupt
		// stored data, not a caller's bad parameter (cf. the unmarshal sibling
		// below) — classify it as DataIntegrity.
		return 0, merr.WrapErrDataIntegrityMsg("parse binlog key failed, key:%s", key)
	}
	segmentID, err := strconv.ParseInt(keyWordGroup[len(keyWordGroup)-2], 10, 64)
	if err != nil {
		return 0, merr.WrapErrDataIntegrity(err, "parse binlog key failed, key:%s", key)
	}
	return segmentID, nil
}

func (kc *Catalog) listBinlogs(ctx context.Context, binlogType storage.BinlogType, collectionID int64) (map[typeutil.UniqueID][]*datapb.FieldBinlog, error) {
	ret := make(map[typeutil.UniqueID][]*datapb.FieldBinlog)

	var err error
	var logPathPrefix string
	switch binlogType {
	case storage.InsertBinlog:
		logPathPrefix = fmt.Sprintf("%s/%d", SegmentBinlogPathPrefix, collectionID)
	case storage.DeleteBinlog:
		logPathPrefix = fmt.Sprintf("%s/%d", SegmentDeltalogPathPrefix, collectionID)
	case storage.StatsBinlog:
		logPathPrefix = fmt.Sprintf("%s/%d", SegmentStatslogPathPrefix, collectionID)
	case storage.BM25Binlog:
		logPathPrefix = fmt.Sprintf("%s/%d", SegmentBM25logPathPrefix, collectionID)
	default:
		err = merr.WrapErrServiceInternalMsg("invalid binlog type: %d", binlogType)
	}
	if err != nil {
		return nil, err
	}

	applyFn := func(key []byte, value []byte) error {
		fieldBinlog := &datapb.FieldBinlog{}
		err := proto.Unmarshal(value, fieldBinlog)
		if err != nil {
			return merr.WrapErrDataIntegrity(err, "failed to unmarshal datapb.FieldBinlog: %d", fieldBinlog.FieldID)
		}

		segmentID, err := kc.parseBinlogKey(string(key))
		if err != nil {
			return merr.Wrapf(err, "prefix:%s", kc.metaRootpath+"/"+logPathPrefix)
		}

		// set log size to memory size if memory size is zero for old segment before v2.4.3
		for i, b := range fieldBinlog.GetBinlogs() {
			if b.GetMemorySize() == 0 {
				fieldBinlog.Binlogs[i].MemorySize = b.GetLogSize()
			}
		}

		// no need to set log path and only store log id
		ret[segmentID] = append(ret[segmentID], fieldBinlog)
		return nil
	}

	err = kc.MetaKv.WalkWithPrefix(ctx, logPathPrefix, kc.paginationSize, applyFn)
	if err != nil {
		return nil, err
	}
	return ret, nil
}

func (kc *Catalog) applyBinlogInfo(segments []*datapb.SegmentInfo, insertLogs, deltaLogs,
	statsLogs, bm25Logs map[typeutil.UniqueID][]*datapb.FieldBinlog,
) error {
	var err error
	for _, segmentInfo := range segments {
		if len(segmentInfo.Binlogs) == 0 {
			segmentInfo.Binlogs = insertLogs[segmentInfo.ID]
		}
		if err = binlog.CompressFieldBinlogs(segmentInfo.Binlogs); err != nil {
			return err
		}

		if len(segmentInfo.Deltalogs) == 0 {
			segmentInfo.Deltalogs = deltaLogs[segmentInfo.ID]
		}
		if err = binlog.CompressFieldBinlogs(segmentInfo.Deltalogs); err != nil {
			return err
		}

		if len(segmentInfo.Statslogs) == 0 {
			segmentInfo.Statslogs = statsLogs[segmentInfo.ID]
		}
		if err = binlog.CompressFieldBinlogs(segmentInfo.Statslogs); err != nil {
			return err
		}

		if len(segmentInfo.Bm25Statslogs) == 0 {
			segmentInfo.Bm25Statslogs = bm25Logs[segmentInfo.ID]
		}
		if err = binlog.CompressFieldBinlogs(segmentInfo.Bm25Statslogs); err != nil {
			return err
		}
	}
	return nil
}

func (kc *Catalog) AddSegment(ctx context.Context, segment *datapb.SegmentInfo) error {
	kvs, err := buildSegmentAndBinlogsKvs(segment)
	if err != nil {
		return err
	}
	return kc.MetaKv.MultiSave(ctx, kvs)
}

// LoadFromSegmentPath loads segment info from persistent storage by given segment path.
// # TESTING ONLY #
func (kc *Catalog) LoadFromSegmentPath(ctx context.Context, colID, partID, segID typeutil.UniqueID) (*datapb.SegmentInfo, error) {
	v, err := kc.MetaKv.Load(ctx, buildSegmentPath(colID, partID, segID))
	if err != nil {
		mlog.Error(ctx, "(testing only) failed to load segment info by segment path")
		return nil, err
	}

	segInfo := &datapb.SegmentInfo{}
	err = proto.Unmarshal([]byte(v), segInfo)
	if err != nil {
		mlog.Error(ctx, "(testing only) failed to unmarshall segment info")
		return nil, err
	}

	return segInfo, nil
}

func (kc *Catalog) AlterSegments(ctx context.Context, segments []*datapb.SegmentInfo, binlogs ...metastore.BinlogsIncrement) error {
	if len(segments) == 0 {
		return nil
	}
	kvs, removals, err := kc.buildAlterSegmentsKvs(ctx, segments, binlogs)
	if err != nil {
		return err
	}

	if err := kc.saveAlteredSegments(ctx, segments, kvs); err != nil {
		return err
	}
	// Explicit removal is required: AlterSegments persists binlogs as
	// independent per-FieldID KVs and listBinlogs rebuilds them via a prefix
	// scan on restart. An operator that structurally drops a FieldBinlog
	// from segment.Binlogs (e.g. when all ChildFields of a column group are
	// claimed by a backfill commit) must also delete the orphan KV, otherwise
	// the stripped group resurrects on the next datacoord start.
	if len(removals) > 0 {
		if err := kc.MetaKv.MultiSaveAndRemove(ctx, nil, removals); err != nil {
			return err
		}
	}
	return nil
}

// L0 completion publishes a replay prefix. On the oversized fallback, binlogs
// must precede target base/cursor records, and every target must precede input
// retirement: a retired L0 is no longer counted as a gap by other completions.
// When the bundle fits, all three stages still commit in one transaction.
func (kc *Catalog) saveAlteredSegments(ctx context.Context, segments []*datapb.SegmentInfo, kvs map[string]string) error {
	retiringL0 := false
	for _, segment := range segments {
		if isRetiringL0(segment) {
			retiringL0 = true
			break
		}
	}
	if !retiringL0 {
		return kc.SaveByBatch(ctx, kvs)
	}
	b := txn.New()
	records := make(map[string]struct{}, len(segments))
	for _, segment := range segments {
		records[buildSegmentPath(segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID())] = struct{}{}
	}
	for key, value := range kvs {
		if _, record := records[key]; !record {
			b.Save(key, value)
		}
	}
	for _, retiring := range []bool{false, true} {
		for _, segment := range segments {
			if isRetiringL0(segment) == retiring {
				key := buildSegmentPath(segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID())
				b.Save(key, kvs[key])
			}
		}
	}
	return txn.Commit(ctx, kc.MetaKv, b)
}

func isRetiringL0(segment *datapb.SegmentInfo) bool {
	return segment.GetLevel() == datapb.SegmentLevel_L0 && segment.GetState() == commonpb.SegmentState_Dropped && segment.GetCompacted()
}

// buildAlterSegmentsKvs computes the persisted key/value writes and orphan
// per-FieldBinlog KV removals for an AlterSegments call. Factored out so
// both Catalog.AlterSegments (batched MultiSave + a follow-up
// MultiSaveAndRemove) and Catalog.Update's SegmentEntry type-switch case
// (accumulated into a single txn.Builder) apply the exact same kv encoding.
func (kc *Catalog) buildAlterSegmentsKvs(ctx context.Context, segments []*datapb.SegmentInfo, binlogs []metastore.BinlogsIncrement) (kvs map[string]string, removals []string, err error) {
	kvs = make(map[string]string)
	for _, segment := range segments {
		// we don't persist binlog fields, but instead store binlogs as independent kvs
		cloned := proto.Clone(segment).(*datapb.SegmentInfo)
		resetBinlogFields(cloned)

		// Row-count reconciliation from binlog arrays is V2-only. V3
		// segments' arrays may be empty (post-cleanup) and their
		// authoritative row count lives on Stats / NumOfRows already.
		if !isV3Segment(segment) {
			segmentutil.ReCalcRowCount(segment, cloned)
		}

		if segment.GetState() == commonpb.SegmentState_Dropped {
			binlogs, err := kc.handleDroppedSegment(ctx, segment)
			if err != nil {
				return nil, nil, err
			}
			maps.Copy(kvs, binlogs)
		}

		k, v, err := buildSegmentKv(cloned)
		if err != nil {
			return nil, nil, err
		}
		kvs[k] = v
	}

	for _, b := range binlogs {
		segment := b.Segment

		// V3 segments persist paths via the LOON manifest — skip writing the
		// per-FieldBinlog KVs entirely. DataCoord scheduling reads
		// SegmentInfo.Stats instead of iterating these arrays.
		if isV3Segment(segment) {
			continue
		}

		binlogKvs, err := buildBinlogKvsWithLogID(
			segment.GetCollectionID(),
			segment.GetPartitionID(),
			segment.GetID(),
			b.GetUpdateBinlogs(),
			b.GetUpdateDeltalogs(),
			b.GetUpdateStatslogs(),
			b.GetUpdateBm25Statslogs())
		if err != nil {
			return nil, nil, err
		}

		maps.Copy(kvs, binlogKvs)

		for _, fid := range b.DroppedBinlogFieldIDs {
			removals = append(removals,
				buildFieldBinlogPath(
					segment.GetCollectionID(),
					segment.GetPartitionID(),
					segment.GetID(),
					fid))
		}
	}

	return kvs, removals, nil
}

func (kc *Catalog) handleDroppedSegment(ctx context.Context, segment *datapb.SegmentInfo) (kvs map[string]string, err error) {
	// V3 segments' GC walks the LOON manifest, not the per-FieldBinlog KVs,
	// so the legacy compatibility write-on-drop has no consumer for them.
	if isV3Segment(segment) {
		return nil, nil
	}
	var has bool
	has, err = kc.hasBinlogPrefix(ctx, segment)
	if err != nil {
		return kvs, err
	}
	// To be compatible with previous implementation, we have to write binlogs on etcd for correct gc.
	if !has {
		kvs, err = buildBinlogKvsWithLogID(segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID(), cloneLogs(segment.GetBinlogs()), cloneLogs(segment.GetDeltalogs()), cloneLogs(segment.GetStatslogs()), cloneLogs(segment.GetBm25Statslogs()))
		if err != nil {
			return kvs, err
		}
	}
	return kvs, err
}

func (kc *Catalog) SaveByBatch(ctx context.Context, kvs map[string]string) error {
	saveFn := func(partialKvs map[string]string) error {
		return kc.MetaKv.MultiSave(ctx, partialKvs)
	}
	maxTxnNum := paramtable.Get().MetaStoreCfg.MaxEtcdTxnNum.GetAsInt()
	err := etcd.SaveByBatchWithLimit(kvs, maxTxnNum, saveFn)
	if err != nil {
		mlog.Error(ctx, "failed to save by batch", mlog.Err(err))
		return err
	}
	return nil
}

func (kc *Catalog) hasBinlogPrefix(ctx context.Context, segment *datapb.SegmentInfo) (bool, error) {
	collectionID, partitionID, segmentID := segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID()
	prefix := buildFieldBinlogPathPrefix(collectionID, partitionID, segmentID)
	hasBinlogPrefix, err := kc.MetaKv.HasPrefix(ctx, prefix)
	if err != nil {
		return false, err
	}

	prefix = buildFieldDeltalogPathPrefix(collectionID, partitionID, segmentID)
	hasDeltaPrefix, err := kc.MetaKv.HasPrefix(ctx, prefix)
	if err != nil {
		return false, err
	}

	prefix = buildFieldStatslogPathPrefix(collectionID, partitionID, segmentID)
	hasStatsPrefix, err := kc.MetaKv.HasPrefix(ctx, prefix)
	if err != nil {
		return false, err
	}

	return hasBinlogPrefix || hasDeltaPrefix || hasStatsPrefix, nil
}

// buildDroppedSegmentKvs computes the record-only key/value writes for a
// batch of segments. Factored out so both Catalog.SaveDroppedSegmentsInBatch
// (batched MultiSave) and Catalog.Update's ActionUpdate segment path
// (accumulated into a single txn.Builder) apply the exact same kv encoding:
// segment-only KVs (no binlog KVs, no handleDroppedSegment compat writes) -
// deliberately distinct from buildAlterSegmentsKvs, which additionally
// persists binlog KVs for the ActionAdd path.
func buildDroppedSegmentKvs(segments []*datapb.SegmentInfo) (map[string]string, error) {
	kvs := make(map[string]string)
	for _, s := range segments {
		key := buildSegmentPath(s.GetCollectionID(), s.GetPartitionID(), s.GetID())
		noBinlogsSegment, _, _, _, _ := CloneSegmentWithExcludeBinlogs(s)
		// `s` is not mutated above. Also, `noBinlogsSegment` is a cloned version of `s`.
		// Row-count reconciliation from binlog arrays is V2-only, matching
		// buildAlterSegmentsKvs: a V3 segment's arrays may legitimately be empty
		// and recomputing from them would persist zero rows.
		if !isV3Segment(s) {
			segmentutil.ReCalcRowCount(s, noBinlogsSegment)
		}
		segBytes, err := marshalSegmentInfo(noBinlogsSegment)
		if err != nil {
			return nil, merr.WrapErrSerializationFailed(err, "marshal segment: %d", s.GetID())
		}
		kvs[key] = segBytes
	}
	return kvs, nil
}

func (kc *Catalog) SaveDroppedSegmentsInBatch(ctx context.Context, segments []*datapb.SegmentInfo) error {
	if len(segments) == 0 {
		return nil
	}

	kvs, err := buildDroppedSegmentKvs(segments)
	if err != nil {
		return err
	}

	saveFn := func(partialKvs map[string]string) error {
		return kc.MetaKv.MultiSave(ctx, partialKvs)
	}
	maxTxnNum := paramtable.Get().MetaStoreCfg.MaxEtcdTxnNum.GetAsInt()
	if err := etcd.SaveByBatchWithLimit(kvs, maxTxnNum, saveFn); err != nil {
		return err
	}

	return nil
}

func (kc *Catalog) DropSegment(ctx context.Context, segment *datapb.SegmentInfo) error {
	segKey := buildSegmentPath(segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID())
	binlogPrefix := fmt.Sprintf("%s/%d/%d/%d/", SegmentBinlogPathPrefix, segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID())
	deltalogPrefix := fmt.Sprintf("%s/%d/%d/%d/", SegmentDeltalogPathPrefix, segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID())
	statelogPrefix := fmt.Sprintf("%s/%d/%d/%d/", SegmentStatslogPathPrefix, segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID())
	bm25logPrefix := fmt.Sprintf("%s/%d/%d/%d/", SegmentBM25logPathPrefix, segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID())

	keys := []string{segKey, binlogPrefix, deltalogPrefix, statelogPrefix, bm25logPrefix}
	if err := kc.MetaKv.MultiSaveAndRemoveWithPrefix(ctx, nil, keys); err != nil {
		return err
	}

	return nil
}

func (kc *Catalog) SaveDataView(ctx context.Context, dataView *viewpb.DataViewOfCollection) error {
	key := buildDataViewVersionKey(
		dataView.GetCollectionId(),
		dataView.GetDataVersion().GetStreamingVersion(),
		dataView.GetDataVersion().GetCompactVersion(),
	)
	value, err := proto.Marshal(dataView)
	if err != nil {
		return err
	}
	return kc.MetaKv.Save(ctx, key, string(value))
}

func (kc *Catalog) ListDataViews(ctx context.Context, collectionID int64) ([]*viewpb.DataViewOfCollection, error) {
	return kc.listDataViewsWithPrefix(ctx, buildDataViewVersionPrefix(collectionID))
}

func (kc *Catalog) ListAllDataViews(ctx context.Context) ([]*viewpb.DataViewOfCollection, error) {
	return kc.listDataViewsWithPrefix(ctx, DataViewPrefix+"/")
}

func (kc *Catalog) listDataViewsWithPrefix(ctx context.Context, prefix string) ([]*viewpb.DataViewOfCollection, error) {
	dataViews := make([]*viewpb.DataViewOfCollection, 0)
	applyFn := func(key []byte, value []byte) error {
		dataView := &viewpb.DataViewOfCollection{}
		if err := proto.Unmarshal(value, dataView); err != nil {
			// Skip one corrupt value instead of aborting the whole walk: a
			// single unmarshalable key would otherwise fail ListAllDataViews
			// on every attempt and block Coordinator startup (the manager's
			// per-view validation can only run on values that unmarshal).
			mlog.Warn(context.TODO(), "skip unmarshalable DataView key during ListAllDataViews",
				mlog.String("key", string(key)),
				mlog.Err(err))
			return nil
		}
		dataViews = append(dataViews, dataView)
		return nil
	}

	if err := kc.MetaKv.WalkWithPrefix(ctx, prefix, kc.paginationSize, applyFn); err != nil {
		return nil, err
	}
	return dataViews, nil
}

func (kc *Catalog) DropDataView(ctx context.Context, collectionID int64, dataVersion *viewpb.DataVersion) error {
	return kc.MetaKv.Remove(ctx, buildDataViewVersionKey(
		collectionID,
		dataVersion.GetStreamingVersion(),
		dataVersion.GetCompactVersion(),
	))
}

func (kc *Catalog) DropDataViews(ctx context.Context, collectionID int64) error {
	return kc.MetaKv.RemoveWithPrefix(ctx, buildDataViewVersionPrefix(collectionID))
}

func (kc *Catalog) getBinlogsWithPrefix(ctx context.Context, binlogType storage.BinlogType, collectionID, partitionID,
	segmentID typeutil.UniqueID,
) ([]string, []string, error) {
	var binlogPrefix string
	switch binlogType {
	case storage.InsertBinlog:
		binlogPrefix = buildFieldBinlogPathPrefix(collectionID, partitionID, segmentID)
	case storage.DeleteBinlog:
		binlogPrefix = buildFieldDeltalogPathPrefix(collectionID, partitionID, segmentID)
	case storage.StatsBinlog:
		binlogPrefix = buildFieldStatslogPathPrefix(collectionID, partitionID, segmentID)
	default:
		return nil, nil, merr.WrapErrServiceInternalMsg("invalid binlog type: %d", binlogType)
	}
	keys, values, err := kc.MetaKv.LoadWithPrefix(ctx, binlogPrefix)
	if err != nil {
		return nil, nil, err
	}
	return keys, values, nil
}

// GcConfirm returns true if related collection/partition is not found.
// DataCoord will remove all the meta eventually after GC is finished.
func (kc *Catalog) GcConfirm(ctx context.Context, collectionID, partitionID typeutil.UniqueID) bool {
	prefix := buildCollectionPrefix(collectionID)
	if partitionID != common.AllPartitionsID {
		prefix = buildPartitionPrefix(collectionID, partitionID)
	}
	exists, err := kc.MetaKv.HasPrefix(ctx, prefix)
	if err != nil {
		// error case can be regarded as not finished.
		return false
	}
	return !exists
}

func (kc *Catalog) GetCurrentPartitionStatsVersion(ctx context.Context, collID, partID int64, vChannel string) (int64, error) {
	key := buildCurrentPartitionStatsVersionPath(collID, partID, vChannel)
	valueStr, err := kc.MetaKv.Load(ctx, key)
	if err != nil {
		if errors.Is(err, merr.ErrIoKeyNotFound) {
			return 0, nil
		}
		return 0, err
	}

	return strconv.ParseInt(valueStr, 10, 64)
}

func (kc *Catalog) DropCurrentPartitionStatsVersion(ctx context.Context, collID, partID int64, vChannel string) error {
	key := buildCurrentPartitionStatsVersionPath(collID, partID, vChannel)
	return kc.MetaKv.Remove(ctx, key)
}
