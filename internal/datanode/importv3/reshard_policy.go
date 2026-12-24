// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

package importv3

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	importv3pb "github.com/milvus-io/milvus/pkg/v3/proto/importv3pb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// A bucket and its packed writer use the same share.
type writeSpec struct {
	req            *datapb.ReshardTaskRequest
	plan           *importv3pb.ReshardTaskPlan
	fragmentSchema *schemapb.CollectionSchema
	sortFields     []int64
	pluginContext  *indexcgopb.StoragePluginContext
	writers        taskcost.WriterPlan
}

// sourceSpec is the immutable configuration one source read and its prepare
// stage need: the chunk manager and per-file reader inputs, the normalize and
// function contract.
type sourceSpec struct {
	cm               storage.ChunkManager
	collectionSchema *schemapb.CollectionSchema
	options          importutilv2.Options
	storageConfig    *indexpb.StorageConfig
	pluginContext    *indexcgopb.StoragePluginContext
	bufferSize       int64
	// backup sources already carry every function output column; ordinary
	// sources get theirs computed during the run so fragments are uniform either
	// way.
	backup              bool
	snapshotL0Sources   []*internalpb.SnapshotImportL0Source
	snapshotDeleteBytes int64
}

type reshardPolicy struct {
	slot         int64
	basis        int64
	memoryBudget int64
	source       sourceSpec
	write        writeSpec
}

func getReshardPolicy(req *datapb.ReshardTaskRequest, plan *importv3pb.ReshardTaskPlan, memoryBudget int64) (*reshardPolicy, error) {
	backup := importutilv2.IsBackup(plan.GetOptions())
	fragmentSchema := importutilv2.FragmentSchema(plan.GetCollectionSchema(), backup)
	sortFields, err := importutilv2.SortFieldIDs(plan.GetCollectionSchema())
	if err != nil {
		return nil, err
	}
	buckets := len(plan.GetVchannels()) * len(plan.GetPartitionIds())
	if buckets == 0 {
		return nil, merr.WrapErrImportSysFailedMsg("reshard plan has no destinations")
	}
	if plan.GetFragmentSize() <= 0 {
		return nil, merr.WrapErrImportSysFailedMsg("invalid ReshardTask fragment size %d", plan.GetFragmentSize())
	}
	basis := taskcost.ImportReadBasis(req.GetReadBasisBytes(), memoryBudget)
	budget := taskcost.NewBudget(basis)
	return &reshardPolicy{
		slot:         max(1, req.GetSlot()),
		basis:        basis,
		memoryBudget: memoryBudget,
		source: sourceSpec{
			collectionSchema:    plan.GetCollectionSchema(),
			options:             plan.GetOptions(),
			storageConfig:       req.GetStorageConfig(),
			bufferSize:          budget.ReadBatchBytes(1),
			backup:              backup,
			snapshotL0Sources:   plan.GetSnapshotL0Sources(),
			snapshotDeleteBytes: plan.GetSnapshotDeleteBytes(),
		},
		write: writeSpec{
			req:            req,
			plan:           plan,
			fragmentSchema: fragmentSchema,
			sortFields:     sortFields,
			writers:        budget.Writers(buckets, true),
		},
	}, nil
}
