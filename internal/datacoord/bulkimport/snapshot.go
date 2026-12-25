// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package bulkimport

import (
	"context"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/snapshotio/storage"
	milvusstorage "github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

// cancelInactiveSnapshotPreparations is called each checker tick, including
// for jobs whose channels are not ready. A terminal job must not keep doing I/O.
func (c *Checker) cancelInactiveSnapshotPreparations() {
	c.prepareMu.Lock()
	defer c.prepareMu.Unlock()
	for id, cancel := range c.preparing {
		job := c.ImportMeta.GetJob(c.Ctx, id)
		if job == nil || job.GetState() != internalpb.ImportJobState_Pending || !importutilv2.IsSnapshotPreparation(job.GetFiles()) {
			cancel()
		}
	}
}

func (c *Checker) scheduleSnapshotPreparation(job ImportJob) {
	c.prepareMu.Lock()
	// A fixed small bound prevents a backlog from creating one goroutine and
	// source client per pending job. The next checker tick admits queued work.
	if c.prepareClosed || c.preparing[job.GetJobID()] != nil || len(c.preparing) >= 4 {
		c.prepareMu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(c.Ctx)
	if job.GetTimeoutTs() != 0 {
		cancel()
		deadline, _ := tsoutil.ParseTS(job.GetTimeoutTs())
		ctx, cancel = context.WithDeadline(c.Ctx, deadline)
	}
	if c.preparing == nil {
		c.preparing = make(map[int64]context.CancelFunc)
	}
	c.preparing[job.GetJobID()] = cancel
	c.prepareWG.Add(1)
	c.prepareMu.Unlock()
	go func() {
		defer c.prepareWG.Done()
		defer func() {
			cancel()
			c.prepareMu.Lock()
			delete(c.preparing, job.GetJobID())
			c.prepareMu.Unlock()
		}()
		c.prepareSnapshotJob(ctx, job)
	}()
}

func (c *Checker) prepareSnapshotJob(ctx context.Context, job ImportJob) {
	// Recovered jobs must validate the reference before doing source I/O.
	err := importutilv2.ValidateImportPlan(job.GetFiles(), job.GetOptions(), nil)
	var files []*internalpb.ImportFile
	var options importutilv2.Options
	var sources []*internalpb.SnapshotImportL0Source
	if err == nil {
		var metadata *datapb.SnapshotMetadata
		metadata, err = readSnapshotImportMetadata(ctx, c.Meta.ChunkManager, job.GetOptions())
		uri, _ := funcutil.GetAttrByKeyFromRepeatedKV(importutilv2.SnapshotSourceURI, job.GetOptions())
		if err == nil {
			files, options, sources, err = expandSnapshotImportFiles(ctx, job.GetPartitionIDs(), c.Meta.ChunkManager, job.GetSchema(),
				uri, job.GetOptions(), metadata)
		}
	}
	if ctx.Err() != nil {
		return // Cancellation/leadership loss never publishes a partial plan.
	}
	if err == nil {
		start, _, allocErr := c.alloc.AllocN(int64(len(files)))
		if allocErr != nil {
			mlog.Warn(ctx, "failed to allocate snapshot import file IDs", mlog.FieldJobID(job.GetJobID()), mlog.Err(allocErr))
			return // Retry preparation on the next tick; nothing was dispatched.
		}
		for i, file := range files {
			file.Id = start + int64(i)
		}
		// Expansion can rebase paths and add external/routing descriptors after
		// its intermediate checks. Validate the complete durable plan, including
		// allocated IDs, before publishing any executable files to the checker.
		err = importutilv2.ValidateImportPlan(files, options, sources)
	}
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		if saveErr := c.ImportMeta.UpdateJob(ctx, job.GetJobID(), func(current ImportJob) {
			if current.GetState() != internalpb.ImportJobState_Pending || !importutilv2.IsSnapshotPreparation(current.GetFiles()) {
				return
			}
			UpdateJobState(internalpb.ImportJobState_Failed)(current)
			UpdateJobReason(err.Error())(current)
		}); saveErr != nil {
			mlog.Warn(ctx, "failed to persist snapshot preparation failure", mlog.FieldJobID(job.GetJobID()), mlog.Err(saveErr))
		}
		return
	}
	err = c.ImportMeta.UpdateJob(ctx, job.GetJobID(), func(current ImportJob) {
		// UpdateJob holds the metadata lock and refuses terminal updates. Keep
		// the preparation/expanded transition atomic with files and inventories;
		// replay after a failed save is safe and never creates duplicate tasks.
		if current.GetState() != internalpb.ImportJobState_Pending || !importutilv2.IsSnapshotPreparation(current.GetFiles()) {
			return
		}
		j := current.(*Job)
		j.Files, j.Options, j.SnapshotL0Sources = files, options, sources
	})
	if err != nil {
		mlog.Warn(ctx, "failed to persist expanded snapshot import", mlog.FieldJobID(job.GetJobID()), mlog.Err(err))
	}
}

// readSnapshotImportMetadata reopens the exact reference validated by the
// Pending job.
func readSnapshotImportMetadata(ctx context.Context, cm milvusstorage.ChunkManager, options importutilv2.Options) (*datapb.SnapshotMetadata, error) {
	return importutilv2.ReadSnapshotImportMetadata(ctx, cm, options)
}

// PrepareSnapshotImportFiles records the top-level metadata URI and layout
// in WAL body options; it never embeds the metadata itself.
// Segment metadata and physical manifest I/O belong to Pending/PreImport, not the
// user-facing create RPC. A version-9 descriptor is not executable by a worker.
// BroadcastImport validates the completed descriptor before broadcasting it.
func PrepareSnapshotImportFiles(ctx context.Context, partitions []int64, cm milvusstorage.ChunkManager,
	schema *schemapb.CollectionSchema, files []*internalpb.ImportFile, options importutilv2.Options,
) ([]*internalpb.ImportFile, importutilv2.Options, error) {
	if err := importutilv2.ValidateImportSourceOptions(options); err != nil {
		return nil, nil, err
	}
	if !importutilv2.IsSnapshotSource(options) {
		return files, options, nil
	}
	if cm == nil {
		return nil, nil, merr.WrapErrServiceInternalMsg("chunk manager cannot be nil")
	}
	if len(files) != 1 || len(files[0].GetPaths()) != 1 {
		return nil, nil, merr.WrapErrImportFailedMsg("snapshot-source import requires exactly one metadata URI")
	}
	uri := strings.TrimSpace(files[0].GetPaths()[0])
	bucket, _, _, err := storage.ParseForeignURI(uri)
	if err != nil {
		return nil, nil, err
	}
	if importutilv2.HasExternalSource(options) {
		if bucket == "" {
			return nil, nil, merr.WrapErrImportFailedMsg("snapshot-source import with external_spec requires a complete metadata URI")
		}
	} else {
		if err := storage.ValidateInstanceSnapshotImportURI(storage.InstanceConfigFromParamtable(paramtable.Get()), uri); err != nil {
			return nil, nil, err
		}
	}
	cm, _, err = importutilv2.ResolveSnapshotImportStorage(ctx, cm, nil, uri, options)
	if err != nil {
		return nil, nil, err
	}
	reader := storage.NewSnapshotReader(cm)
	metadata, err := reader.ReadMetadata(ctx, uri)
	if err != nil {
		return nil, nil, err
	}
	snapshot, err := reader.ReadSnapshotFromMetadata(ctx, uri, metadata, false)
	if err != nil {
		return nil, nil, err
	}
	if err := storage.RebaseBareImportSelfContainedSnapshot(uri, metadata.GetSnapshotInfo().GetS3Location(), snapshot); err != nil {
		return nil, nil, err
	}
	if err := storage.ValidateSnapshotMetadataLocation(uri, snapshot.SnapshotInfo); err != nil {
		return nil, nil, err
	}
	if err := storage.ValidateSnapshotImportPaths(uri, snapshot, nil); err != nil {
		return nil, nil, err
	}
	options, err = prepareSnapshotImportOptions(schema, snapshot.Collection.GetSchema(), options)
	if err != nil {
		return nil, nil, err
	}
	if _, err := resolveSnapshotPartitionMapping(snapshot.Collection.GetPartitions(), partitions, schema, options); err != nil {
		return nil, nil, err
	}
	layout := "referenced"
	switch snapshot.Layout {
	case datapb.SnapshotLayout_SnapshotLayoutReferenced:
	case datapb.SnapshotLayout_SnapshotLayoutSelfContained:
		layout = "self-contained"
	default:
		return nil, nil, merr.WrapErrImportFailedMsg("unsupported snapshot layout: %s", snapshot.Layout.String())
	}
	options = append(append(importutilv2.Options(nil), options...),
		&commonpb.KeyValuePair{Key: importutilv2.SnapshotSourceURI, Value: uri},
		&commonpb.KeyValuePair{Key: importutilv2.SnapshotLayout, Value: layout})
	files = []*internalpb.ImportFile{{SnapshotSource: &internalpb.SnapshotImportSource{
		Version: importutilv2.SnapshotPreparationVersion,
	}}}
	return files, options, nil
}

// expandSnapshotImportFiles preserves the V2 catalog-embedded expansion contract
// (256 KiB ceiling, sequential reads) by delegating to the shared expander.
func expandSnapshotImportFiles(
	ctx context.Context,
	targetPartitionIDs []int64,
	cm milvusstorage.ChunkManager,
	targetSchema *schemapb.CollectionSchema,
	metadataURI string,
	options importutilv2.Options,
	metadata *datapb.SnapshotMetadata,
) ([]*internalpb.ImportFile, importutilv2.Options, []*internalpb.SnapshotImportL0Source, error) {
	expanded, err := importutilv2.ExpandSnapshotImportSource(
		ctx, targetPartitionIDs, cm, targetSchema, metadataURI, options, metadata,
		importutilv2.SnapshotExpandOptions{
			MaxPlanBytes: importutilv2.SnapshotSourcePlanMaxBytes,
		},
	)
	if err != nil {
		return nil, nil, nil, err
	}
	files := make([]*internalpb.ImportFile, len(expanded.Files))
	for i, entry := range expanded.Files {
		files[i] = entry.File
	}
	return files, expanded.Options, expanded.L0Sources, nil
}

func resolveSnapshotPartitionMapping(sourcePartitions map[string]int64, targetIDs []int64,
	schema *schemapb.CollectionSchema, options importutilv2.Options,
) (map[int64]int64, error) {
	return importutilv2.ResolveSnapshotPartitionMapping(sourcePartitions, targetIDs, schema, options)
}

func attachSnapshotImportSources(ctx context.Context, cm milvusstorage.ChunkManager, metadataPath string,
	snapshot *storage.SnapshotData, data, deltas []*datapb.SegmentDescription, files []*internalpb.ImportFile,
	withSourceScope bool,
) ([]*internalpb.SnapshotImportL0Source, error) {
	return importutilv2.AttachSnapshotImportSources(ctx, cm, metadataPath, snapshot, data, deltas, files, withSourceScope, importutilv2.SnapshotSourcePlanMaxBytes)
}

func prepareSnapshotImportOptions(target, source *schemapb.CollectionSchema, options importutilv2.Options) (importutilv2.Options, error) {
	return importutilv2.PrepareSnapshotImportOptions(target, source, options)
}
