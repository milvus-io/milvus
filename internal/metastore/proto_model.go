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

package metastore

import (
	"context"
	"reflect"
	"strconv"

	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// registerProtoType registers a model type whose values are T, a proto
// message pointer, stored with proto.Marshal at root/{coordinate}. Its
// records load without the coordinate check, as the typed list methods it
// replaces loaded them.
func registerProtoType[T proto.Message](root string, depth int, coordinate func(T) []string) *ModelType {
	return RegisterModelType(protoModelType(root, depth, coordinate))
}

// protoModelType returns the model type registerProtoType registers.
func protoModelType[T proto.Message](root string, depth int, coordinate func(T) []string) ModelType {
	goType := reflect.TypeOf((*T)(nil)).Elem()
	return ModelType{
		Root:   root,
		Depth:  depth,
		GoType: goType,
		Coordinate: func(v any) []string {
			return coordinate(v.(T))
		},
		Marshal: func(v any) ([]byte, error) {
			return proto.Marshal(v.(T))
		},
		Unmarshal: func(_ []string, value []byte) (any, error) {
			m := reflect.New(goType.Elem()).Interface().(T)
			if err := proto.Unmarshal(value, m); err != nil {
				return nil, err
			}
			return m, nil
		},
	}
}

// id formats an ID coordinate component.
func id(v int64) string {
	return strconv.FormatInt(v, 10)
}

// save returns an UpdateAction that creates or replaces the record of v.
func save(v any) UpdateAction {
	return UpdateAction{Type: ActionUpdate, Entry: v}
}

// drop returns an UpdateAction that removes the record of v, a value that
// carries only the record's coordinate.
func drop(v any) UpdateAction {
	return UpdateAction{Type: ActionDelete, Entry: v}
}

// dropSubtree returns an UpdateAction that removes every record of t under
// coordinate, a prefix (see Subtree).
func dropSubtree(t *ModelType, coordinate ...string) UpdateAction {
	return UpdateAction{Type: ActionDelete, Entry: Subtree{Type: t, Coordinate: coordinate}}
}

// parseIDs parses the leading n components of a record's coordinate as
// IDs. A key that does not have them is corrupt.
func parseIDs(coordinate []string, n int) ([]int64, error) {
	if len(coordinate) < n {
		return nil, merr.WrapErrDataIntegrityMsg("coordinate %q has fewer than %d ids", coordinate, n)
	}
	ids := make([]int64, n)
	for i := range ids {
		v, err := strconv.ParseInt(coordinate[i], 10, 64)
		if err != nil {
			return nil, merr.WrapErrDataIntegrity(err, "invalid id in coordinate %q", coordinate)
		}
		ids[i] = v
	}
	return ids, nil
}

// hasAny reports whether a record of t is stored under coordinate, a
// prefix.
func hasAny(ctx context.Context, c GenericCatalog, t *ModelType, coordinate []string) (bool, error) {
	listed, err := c.List(ctx, t, coordinate, ListOptions{Limit: 1})
	if err != nil {
		return false, err
	}
	return len(listed.Values) > 0, nil
}

// ListValues lists the records of t under coordinate (see
// GenericCatalog.List) and returns them as values of T, t's Go type.
func ListValues[T any](ctx context.Context, c GenericCatalog, t *ModelType, coordinate []string) ([]T, error) {
	listed, err := c.List(ctx, t, coordinate, ListOptions{})
	if err != nil {
		return nil, err
	}
	values := make([]T, 0, len(listed.Values))
	for _, v := range listed.Values {
		values = append(values, v.(T))
	}
	return values, nil
}

// Writes reports whether actions write a record of t.
func Writes(actions []UpdateAction, t *ModelType) bool {
	return lo.ContainsBy(actions, func(action UpdateAction) bool {
		got, ok := ModelTypeOf(action.Entry)
		return ok && got == t
	})
}
