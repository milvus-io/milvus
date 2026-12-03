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

package mocks

import (
	"context"
	"reflect"
	"strconv"
	"sync/atomic"

	"github.com/samber/lo"
	"github.com/stretchr/testify/mock"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

// Helpers for expectations on the generic catalog primitives. They are
// hand-written; mockery leaves this file alone.

// SaveOf matches one Update argument that saves a value of t.
func SaveOf(t *metastore.ModelType) any {
	return actionOf(t, metastore.ActionAdd, metastore.ActionUpdate)
}

// DropOf matches one Update argument that deletes a record of t.
func DropOf(t *metastore.ModelType) any {
	return actionOf(t, metastore.ActionDelete)
}

func actionOf(t *metastore.ModelType, types ...metastore.ActionType) any {
	return mock.MatchedBy(func(a metastore.UpdateAction) bool {
		got, ok := metastore.ModelTypeOf(a.Entry)
		return ok && got == t && lo.Contains(types, a.Type)
	})
}

// expectUpdates expects, any number of times, an Update of 1 to max
// actions that each match matcher, and answers with ret. The mock takes
// the actions as separate arguments, so each count is an expectation.
func expectUpdates(c *GenericCatalog, matcher any, max int, ret any) []*mock.Call {
	calls := make([]*mock.Call, 0, max)
	for n := 1; n <= max; n++ {
		args := []any{mock.Anything}
		for i := 0; i < n; i++ {
			args = append(args, matcher)
		}
		calls = append(calls, c.On("Update", args...).Return(ret).Maybe())
	}
	return calls
}

// ExpectSaves expects, any number of times, an Update that saves one to
// eight values of t and returns err.
func ExpectSaves(c *GenericCatalog, t *metastore.ModelType, err error) {
	expectUpdates(c, SaveOf(t), 8, err)
}

// TypeIn matches a model type argument that is one of types.
func TypeIn(types ...*metastore.ModelType) any {
	return mock.MatchedBy(func(t *metastore.ModelType) bool {
		return lo.Contains(types, t)
	})
}

// ListResultOf returns a List result holding the elements of values, a
// slice of a model type's Go type, or nil.
func ListResultOf(values any) metastore.ListResult {
	var res metastore.ListResult
	if values == nil {
		return res
	}
	v := reflect.ValueOf(values)
	for i := 0; i < v.Len(); i++ {
		res.Values = append(res.Values, v.Index(i).Interface())
	}
	return res
}

// ChannelCheckpointsResult returns a List result of the channel checkpoints
// in positions, keyed by vchannel. Each value is a copy named after its key,
// as the catalog decodes it; a nil position lists as an empty one.
func ChannelCheckpointsResult(positions map[string]*msgpb.MsgPosition) metastore.ListResult {
	var res metastore.ListResult
	for channel, pos := range positions {
		if pos == nil {
			pos = &msgpb.MsgPosition{}
		} else {
			pos = proto.Clone(pos).(*msgpb.MsgPosition)
		}
		pos.ChannelName = channel
		res.Values = append(res.Values, pos)
	}
	return res
}

// OnSaved adapts a callback on one saved value of type T to the callback of
// an Update expectation; it calls f with the value of the first action.
func OnSaved[T any](f func(ctx context.Context, v T) error) func(context.Context, ...metastore.UpdateAction) error {
	return func(ctx context.Context, actions ...metastore.UpdateAction) error {
		return f(ctx, actions[0].Entry.(T))
	}
}

// RunSaved is OnSaved for a Run callback.
func RunSaved[T any](f func(ctx context.Context, v T)) func(context.Context, ...metastore.UpdateAction) {
	return func(ctx context.Context, actions ...metastore.UpdateAction) {
		f(ctx, actions[0].Entry.(T))
	}
}

// binlogTypes are the model types of the four kinds of V2 segment binlog,
// and segmentTypes those of a segment: its record and its binlogs.
var (
	binlogTypes = []*metastore.ModelType{
		metastore.InsertBinlogType, metastore.DeltaBinlogType,
		metastore.StatsBinlogType, metastore.BM25BinlogType,
	}
	segmentTypes = append([]*metastore.ModelType{metastore.SegmentType}, binlogTypes...)
)

// SegmentAction matches one Update argument that writes or removes a
// segment record or binlog, or a subtree of a segment's binlogs.
func SegmentAction() any {
	return mock.MatchedBy(isSegmentAction)
}

func isSegmentAction(a metastore.UpdateAction) bool {
	if subtree, ok := a.Entry.(metastore.Subtree); ok {
		return lo.Contains(segmentTypes, subtree.Type)
	}
	t, ok := metastore.ModelTypeOf(a.Entry)
	return ok && lo.Contains(segmentTypes, t)
}

// maxSegmentActions bounds the number of actions of an Update that
// ExpectSegmentWrites accepts.
const maxSegmentActions = 32

// SegmentWrites are the expectations ExpectSegmentWrites sets.
type SegmentWrites struct {
	unset *atomic.Bool
}

// Unset stops the expectations from matching, so later ones answer
// instead. mock.Call.Unset cannot find a call whose arguments are
// mock.MatchedBy matchers, so the matchers check a flag instead.
func (w SegmentWrites) Unset() {
	w.unset.Store(true)
}

// ExpectSegmentWrites expects, any number of times, an Update of 1 to
// maxSegmentActions segment actions (SegmentAction), as metastore.AddSegment,
// AlterSegments, UpdateSegment and DropSegment write them. It answers with
// ret: an error, or a func(context.Context, ...metastore.UpdateAction) error.
// It also answers the stored-binlog lookups of AlterSegments for a dropped
// segment: none are stored.
func ExpectSegmentWrites(c *GenericCatalog, ret any) SegmentWrites {
	unset := &atomic.Bool{}
	expectUpdates(c, mock.MatchedBy(func(a metastore.UpdateAction) bool {
		return !unset.Load() && isSegmentAction(a)
	}), maxSegmentActions, ret)
	c.On("List", mock.Anything, mock.MatchedBy(func(t *metastore.ModelType) bool {
		return !unset.Load() && lo.Contains(binlogTypes, t)
	}), mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	return SegmentWrites{unset: unset}
}

// SegmentsOf returns the segment records among actions, in order.
func SegmentsOf(actions []metastore.UpdateAction) []*datapb.SegmentInfo {
	var segments []*datapb.SegmentInfo
	for _, action := range actions {
		if segment, ok := action.Entry.(*datapb.SegmentInfo); ok {
			segments = append(segments, segment)
		}
	}
	return segments
}

// ExpectListSegments expects the segment load of metastore.ListSegments for
// collectionID (an int64, or mock.Anything for any collection). It lists
// segments themselves, which keep their binlogs on the records, or fails
// with err; the returned call is the record list, to bound its count.
func ExpectListSegments(c *GenericCatalog, collectionID any, segments []*datapb.SegmentInfo, err error) *mock.Call {
	return ExpectListSegmentsFunc(c, collectionID, func() ([]*datapb.SegmentInfo, error) { return segments, err })
}

// ExpectListSegmentsFunc is ExpectListSegments listing what list returns
// at each load.
func ExpectListSegmentsFunc(c *GenericCatalog, collectionID any, list func() ([]*datapb.SegmentInfo, error)) *mock.Call {
	prefix := any(mock.Anything)
	if id, ok := collectionID.(int64); ok {
		prefix = []string{strconv.FormatInt(id, 10)}
	}
	c.On("List", mock.Anything, TypeIn(binlogTypes...), prefix, mock.Anything).
		Return(metastore.ListResult{}, nil).Maybe()
	return c.On("List", mock.Anything, metastore.SegmentType, prefix, mock.Anything).
		Return(func(context.Context, *metastore.ModelType, []string, metastore.ListOptions) (metastore.ListResult, error) {
			segments, err := list()
			return ListResultOf(segments), err
		})
}

// ExpectHasSegments answers the segment lookup of metastore.HasSegments,
// which GC confirmation makes, with has.
func ExpectHasSegments(c *GenericCatalog, has bool) *mock.Call {
	var values []*datapb.SegmentInfo
	if has {
		values = append(values, &datapb.SegmentInfo{})
	}
	return c.On("List", mock.Anything, metastore.SegmentType, mock.Anything,
		mock.MatchedBy(func(o metastore.ListOptions) bool { return o.Limit == 1 })).
		Return(ListResultOf(values), nil)
}
