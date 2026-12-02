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

	"github.com/samber/lo"
	"github.com/stretchr/testify/mock"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/metastore"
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

// ExpectSaves expects, any number of times, an Update that saves one to
// eight values of t and returns err.
func ExpectSaves(c *DataCoordCatalog, t *metastore.ModelType, err error) {
	for n := 1; n <= 8; n++ {
		args := []any{mock.Anything}
		for i := 0; i < n; i++ {
			args = append(args, SaveOf(t))
		}
		c.On("Update", args...).Return(err).Maybe()
	}
}

// TypeIn matches a model type argument that is one of types.
func TypeIn(types ...*metastore.ModelType) any {
	return mock.MatchedBy(func(t *metastore.ModelType) bool {
		return lo.Contains(types, t)
	})
}

// SavedValue returns the first value of type T that actions save, for a
// patch or hook that reacts to one kind of write.
func SavedValue[T any](actions []metastore.UpdateAction) (T, bool) {
	for _, a := range actions {
		if v, ok := a.Entry.(T); ok && a.Type != metastore.ActionDelete {
			return v, true
		}
	}
	var zero T
	return zero, false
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
