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

package milvusclient

import (
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
)

type LoadCollectionOption interface {
	Request() *milvuspb.LoadCollectionRequest
	CheckInterval() time.Duration
	IsRefresh() bool
}

type loadCollectionOption struct {
	collectionName       string
	interval             time.Duration
	replicaNum           int
	loadFields           []string
	skipLoadDynamicField bool
	isRefresh            bool
	resourceGroups       []string
}

func (opt *loadCollectionOption) Request() *milvuspb.LoadCollectionRequest {
	return &milvuspb.LoadCollectionRequest{
		CollectionName:       opt.collectionName,
		ReplicaNumber:        int32(opt.replicaNum),
		LoadFields:           opt.loadFields,
		SkipLoadDynamicField: opt.skipLoadDynamicField,
		ResourceGroups:       opt.resourceGroups,
		Refresh:              opt.isRefresh,
	}
}

func (opt *loadCollectionOption) CheckInterval() time.Duration {
	return opt.interval
}

func (opt *loadCollectionOption) IsRefresh() bool {
	return opt.isRefresh
}

func (opt *loadCollectionOption) WithReplica(num int) *loadCollectionOption {
	opt.replicaNum = num
	return opt
}

func (opt *loadCollectionOption) WithResourceGroup(resourceGroups ...string) *loadCollectionOption {
	opt.resourceGroups = resourceGroups
	return opt
}

func (opt *loadCollectionOption) WithLoadFields(loadFields ...string) *loadCollectionOption {
	opt.loadFields = loadFields
	return opt
}

func (opt *loadCollectionOption) WithSkipLoadDynamicField(skipFlag bool) *loadCollectionOption {
	opt.skipLoadDynamicField = skipFlag
	return opt
}

func (opt *loadCollectionOption) WithRefresh(isRefresh bool) *loadCollectionOption {
	opt.isRefresh = isRefresh
	return opt
}

// NewLoadCollectionOption creates an option for [Client.LoadCollection].
// Chain WithReplica, WithResourceGroup, WithLoadFields,
// WithSkipLoadDynamicField, or WithRefresh to customize load behavior.
func NewLoadCollectionOption(collectionName string) *loadCollectionOption {
	return &loadCollectionOption{
		collectionName: collectionName,
		// replicaNum:     1, The default value of the replicaNum should be set on the server side
		interval: time.Millisecond * 200,
	}
}

type LoadPartitionsOption interface {
	Request() *milvuspb.LoadPartitionsRequest
	CheckInterval() time.Duration
	IsRefresh() bool
}

var _ LoadPartitionsOption = (*loadPartitionsOption)(nil)

type loadPartitionsOption struct {
	collectionName       string
	partitionNames       []string
	interval             time.Duration
	replicaNum           int
	resourceGroups       []string
	loadFields           []string
	skipLoadDynamicField bool
	isRefresh            bool
}

func (opt *loadPartitionsOption) Request() *milvuspb.LoadPartitionsRequest {
	return &milvuspb.LoadPartitionsRequest{
		CollectionName:       opt.collectionName,
		PartitionNames:       opt.partitionNames,
		ReplicaNumber:        int32(opt.replicaNum),
		LoadFields:           opt.loadFields,
		SkipLoadDynamicField: opt.skipLoadDynamicField,
		ResourceGroups:       opt.resourceGroups,
	}
}

func (opt *loadPartitionsOption) CheckInterval() time.Duration {
	return opt.interval
}

func (opt *loadPartitionsOption) IsRefresh() bool {
	return opt.isRefresh
}

func (opt *loadPartitionsOption) WithReplica(num int) *loadPartitionsOption {
	opt.replicaNum = num
	return opt
}

func (opt *loadPartitionsOption) WithResourceGroup(resourceGroups ...string) *loadPartitionsOption {
	opt.resourceGroups = resourceGroups
	return opt
}

func (opt *loadPartitionsOption) WithLoadFields(loadFields ...string) *loadPartitionsOption {
	opt.loadFields = loadFields
	return opt
}

func (opt *loadPartitionsOption) WithSkipLoadDynamicField(skipFlag bool) *loadPartitionsOption {
	opt.skipLoadDynamicField = skipFlag
	return opt
}

func (opt *loadPartitionsOption) WithRefresh(isRefresh bool) *loadPartitionsOption {
	opt.isRefresh = isRefresh
	return opt
}

// NewLoadPartitionsOption creates an option for [Client.LoadPartitions].
// Chain WithReplica, WithResourceGroup, WithLoadFields,
// WithSkipLoadDynamicField, or WithRefresh to customize load behavior.
func NewLoadPartitionsOption(collectionName string, partitionsNames ...string) *loadPartitionsOption {
	return &loadPartitionsOption{
		collectionName: collectionName,
		partitionNames: partitionsNames,
		// replicaNum:     1, The default value of the replicaNum should be set on the server side
		interval: time.Millisecond * 200,
	}
}

type GetLoadStateOption interface {
	Request() *milvuspb.GetLoadStateRequest
	ProgressRequest() *milvuspb.GetLoadingProgressRequest
}

type getLoadStateOption struct {
	collectionName string
	partitionNames []string
}

func (opt *getLoadStateOption) Request() *milvuspb.GetLoadStateRequest {
	return &milvuspb.GetLoadStateRequest{
		CollectionName: opt.collectionName,
		PartitionNames: opt.partitionNames,
	}
}

func (opt *getLoadStateOption) ProgressRequest() *milvuspb.GetLoadingProgressRequest {
	return &milvuspb.GetLoadingProgressRequest{
		CollectionName: opt.collectionName,
		PartitionNames: opt.partitionNames,
	}
}

// NewGetLoadStateOption creates an option for [Client.GetLoadState].
func NewGetLoadStateOption(collectionName string, partitionNames ...string) *getLoadStateOption {
	return &getLoadStateOption{
		collectionName: collectionName,
		partitionNames: partitionNames,
	}
}

type RefreshLoadOption interface {
	Request() *milvuspb.LoadCollectionRequest
	CheckInterval() time.Duration
}

type refreshLoadOption struct {
	collectionName string
	checkInterval  time.Duration
}

func (opt *refreshLoadOption) Request() *milvuspb.LoadCollectionRequest {
	return &milvuspb.LoadCollectionRequest{
		CollectionName: opt.collectionName,
		Refresh:        true,
	}
}

func (opt *refreshLoadOption) CheckInterval() time.Duration {
	return opt.checkInterval
}

// NewRefreshLoadOption creates an option for [Client.RefreshLoad].
func NewRefreshLoadOption(collectionName string) *refreshLoadOption {
	return &refreshLoadOption{
		collectionName: collectionName,
		checkInterval:  time.Millisecond * 200,
	}
}

type ReleaseCollectionOption interface {
	Request() *milvuspb.ReleaseCollectionRequest
}

var _ ReleaseCollectionOption = (*releaseCollectionOption)(nil)

type releaseCollectionOption struct {
	collectionName string
}

func (opt *releaseCollectionOption) Request() *milvuspb.ReleaseCollectionRequest {
	return &milvuspb.ReleaseCollectionRequest{
		CollectionName: opt.collectionName,
	}
}

// NewReleaseCollectionOption creates an option for [Client.ReleaseCollection].
func NewReleaseCollectionOption(collectionName string) *releaseCollectionOption {
	return &releaseCollectionOption{
		collectionName: collectionName,
	}
}

type ReleasePartitionsOption interface {
	Request() *milvuspb.ReleasePartitionsRequest
}

var _ ReleasePartitionsOption = (*releasePartitionsOption)(nil)

type releasePartitionsOption struct {
	collectionName string
	partitionNames []string
}

func (opt *releasePartitionsOption) Request() *milvuspb.ReleasePartitionsRequest {
	return &milvuspb.ReleasePartitionsRequest{
		CollectionName: opt.collectionName,
		PartitionNames: opt.partitionNames,
	}
}

// NewReleasePartitionsOptions creates an option for [Client.ReleasePartitions].
func NewReleasePartitionsOptions(collectionName string, partitionNames ...string) *releasePartitionsOption {
	return &releasePartitionsOption{
		collectionName: collectionName,
		partitionNames: partitionNames,
	}
}

type FlushOption interface {
	Request() *milvuspb.FlushRequest
	CollectionName() string
	CheckInterval() time.Duration
}

type flushOption struct {
	collectionName string
	interval       time.Duration
}

func (opt *flushOption) Request() *milvuspb.FlushRequest {
	return &milvuspb.FlushRequest{
		CollectionNames: []string{opt.collectionName},
	}
}

func (opt *flushOption) CollectionName() string {
	return opt.collectionName
}

func (opt *flushOption) CheckInterval() time.Duration {
	return opt.interval
}

// NewFlushOption creates an option for [Client.Flush].
func NewFlushOption(collName string) *flushOption {
	return &flushOption{
		collectionName: collName,
		interval:       time.Millisecond * 200,
	}
}

type CompactOption interface {
	Request() *milvuspb.ManualCompactionRequest
}

type compactOption struct {
	collectionName string
	targetSize     int64
}

func (opt *compactOption) Request() *milvuspb.ManualCompactionRequest {
	return &milvuspb.ManualCompactionRequest{
		CollectionName: opt.collectionName,
		TargetSize:     opt.targetSize,
	}
}

// NewCompactOption creates an option for [Client.Compact].
func NewCompactOption(collectionName string) *compactOption {
	return &compactOption{
		collectionName: collectionName,
	}
}

// WithTargetSize sets a target segment size in MB (0 = server default) for the
// compaction. The server interprets ManualCompactionRequest.TargetSize in MB.
func (opt *compactOption) WithTargetSize(targetSize int64) *compactOption {
	opt.targetSize = targetSize
	return opt
}

// OptimizeOption is the option for Client.Optimize.
type OptimizeOption interface {
	CollectionName() string
	TargetSize() string
	CheckInterval() time.Duration
}

type optimizeOption struct {
	collectionName string
	targetSize     string
	interval       time.Duration
}

func (opt *optimizeOption) CollectionName() string { return opt.collectionName }

func (opt *optimizeOption) TargetSize() string { return opt.targetSize }

func (opt *optimizeOption) CheckInterval() time.Duration { return opt.interval }

// NewOptimizeOption returns an OptimizeOption for the given collection. The
// returned OptimizeTask awaits the whole optimize orchestration (wait for
// indexes, force-merge compact, wait for compaction, wait for index rebuild,
// refresh load) every CheckInterval (default 1s).
func NewOptimizeOption(collectionName string) *optimizeOption {
	return &optimizeOption{
		collectionName: collectionName,
		interval:       time.Second,
	}
}

// WithTargetSize sets the target segment size as a string, e.g. "512MB", "1GB",
// "1.2gb"; empty means the server default.
func (opt *optimizeOption) WithTargetSize(targetSize string) *optimizeOption {
	opt.targetSize = targetSize
	return opt
}

type GetCompactionStateOption interface {
	Request() *milvuspb.GetCompactionStateRequest
}

type getCompactionStateOption struct {
	compactionID int64
}

func (opt *getCompactionStateOption) Request() *milvuspb.GetCompactionStateRequest {
	return &milvuspb.GetCompactionStateRequest{
		CompactionID: opt.compactionID,
	}
}

// NewGetCompactionStateOption creates an option for [Client.GetCompactionState].
func NewGetCompactionStateOption(compactionID int64) *getCompactionStateOption {
	return &getCompactionStateOption{
		compactionID: compactionID,
	}
}

// GetCompactionPlansOption is the option for Client.GetCompactionPlans.
type GetCompactionPlansOption interface {
	Request() *milvuspb.GetCompactionPlansRequest
}

type getCompactionPlansOption struct {
	compactionID int64
}

func (opt *getCompactionPlansOption) Request() *milvuspb.GetCompactionPlansRequest {
	return &milvuspb.GetCompactionPlansRequest{
		CompactionID: opt.compactionID,
	}
}

// NewGetCompactionPlansOption returns a GetCompactionPlansOption for the given
// compaction job ID.
func NewGetCompactionPlansOption(compactionID int64) *getCompactionPlansOption {
	return &getCompactionPlansOption{compactionID: compactionID}
}

// ListCompactionTasksOption is the option for Client.ListCompactionTasks.
type ListCompactionTasksOption interface {
	Request() *milvuspb.GetCompactionPlansRequest
}

type listCompactionTasksOption struct {
	collectionName string
}

func (opt *listCompactionTasksOption) Request() *milvuspb.GetCompactionPlansRequest {
	return &milvuspb.GetCompactionPlansRequest{
		CollectionName: opt.collectionName,
	}
}

// NewListCompactionTasksOption returns a ListCompactionTasksOption for the
// given collection.
func NewListCompactionTasksOption(collectionName string) *listCompactionTasksOption {
	return &listCompactionTasksOption{collectionName: collectionName}
}

// ListQuerySegmentsOption is the option for Client.ListQuerySegments.
type ListQuerySegmentsOption interface {
	Request() *milvuspb.GetQuerySegmentInfoRequest
}

type listQuerySegmentsOption struct {
	collectionName string
}

func (opt *listQuerySegmentsOption) Request() *milvuspb.GetQuerySegmentInfoRequest {
	return &milvuspb.GetQuerySegmentInfoRequest{
		CollectionName: opt.collectionName,
	}
}

// NewListQuerySegmentsOption returns a ListQuerySegmentsOption for the given
// collection, matching pymilvus's list_loaded_segments / Java's
// getQuerySegmentInfo.
func NewListQuerySegmentsOption(collectionName string) *listQuerySegmentsOption {
	return &listQuerySegmentsOption{collectionName: collectionName}
}

// FlushAllOption is the option for Client.FlushAll.
type FlushAllOption interface {
	Request() *milvuspb.FlushAllRequest
	CheckInterval() time.Duration
}

type flushAllOption struct {
	interval time.Duration
}

func (opt *flushAllOption) Request() *milvuspb.FlushAllRequest {
	return &milvuspb.FlushAllRequest{}
}

func (opt *flushAllOption) CheckInterval() time.Duration {
	return opt.interval
}

// NewFlushAllOption returns a FlushAllOption that flushes all data in the
// current database. The returned FlushAllTask polls the flush-all state every
// CheckInterval (default 5s, matching pymilvus) until all data is flushed.
func NewFlushAllOption() *flushAllOption {
	return &flushAllOption{interval: 5 * time.Second}
}

// GetFlushAllStateOption is the option for Client.GetFlushAllState.
type GetFlushAllStateOption interface {
	Request() *milvuspb.GetFlushAllStateRequest
}

type getFlushAllStateOption struct {
	flushAllTs uint64
}

func (opt *getFlushAllStateOption) Request() *milvuspb.GetFlushAllStateRequest {
	return &milvuspb.GetFlushAllStateRequest{
		FlushAllTs: opt.flushAllTs,
	}
}

// NewGetFlushAllStateOption returns a GetFlushAllStateOption for the flush-all
// timestamp returned by Client.FlushAll.
func NewGetFlushAllStateOption(flushAllTs uint64) *getFlushAllStateOption {
	return &getFlushAllStateOption{flushAllTs: flushAllTs}
}
