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

package routing

import (
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestPreparingWriteIndexes(t *testing.T) {
	table, err := Compile([]string{"s", "u", "t1", "t2"}, []*etcdpb.CollectionShardInfo{{State: etcdpb.ShardState_ShardSplitSourcePreparing}, {Residues: []uint32{1, 3}}, {State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}}, {State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{2}}}, 4)
	if err != nil {
		t.Fatal(err)
	}
	route := NewWriteRoute(table)
	for i := range 31 {
		id := int64(i)
		h, _ := typeutil.Hash32Int64(id)
		idx, err := route.HashIndexes(&schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{id}}}}, nil)
		if err != nil || route.Target(route.Channels[idx[0]]) != table.LocateByHash(h) {
			t.Fatal(i, idx, err)
		}
	}
	s := "hello"
	idx, err := route.HashIndexes(&schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{s}}}}, nil)
	if err != nil || route.Target(route.Channels[idx[0]]) != table.LocateByHash(typeutil.HashString2Uint32(s)) {
		t.Fatal(idx, err)
	}
	if ((*WriteRoute)(nil)).Target("u").PhysicalWriteVChannel != "u" {
		t.Fatal("legacy route")
	}
	if _, err = route.HashIndexes(&schemapb.IDs{}, nil); err == nil {
		t.Fatal("missing PKs")
	}
}

func TestWriteRouteSamplingUsesTheRarestRequestedOwner(t *testing.T) {
	table, err := Compile([]string{"u", "a", "b"}, []*etcdpb.CollectionShardInfo{{Residues: []uint32{1, 3}}, {Residues: []uint32{0}}, {Residues: []uint32{2}}}, 4)
	if err != nil {
		t.Fatal(err)
	}
	route := NewWriteRoute(table)
	if names := route.ChannelNames(nil); len(names) != 3 || names[0] != "u" {
		t.Fatal(names)
	}
	var legacy *WriteRoute
	if len(legacy.ChannelNames([]string{"s"})) != 1 {
		t.Fatal("legacy sampling")
	}
	ids := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}}
	indexes, err := legacy.HashIndexes(ids, []string{"s"})
	if err != nil || len(indexes) != 2 || indexes[0] != 0 {
		t.Fatal(indexes, err)
	}
	if route.TargetCount(nil) != 3 || legacy.TargetCount([]string{"a", "b"}) != 2 {
		t.Fatal("target count")
	}
	if route.TargetForOffset(1, 0) != 0 || route.TargetForOffset(0, 0) != 1 || route.TargetForOffset(2, 0) != 2 || legacy.TargetForOffset(3, 2) != 1 {
		t.Fatal("target for offset")
	}
	// Target 0 ("u") owns 2/4 residues -> ceil(3*4/2)=6; Target 1 ("a") owns 1/4 -> ceil(1*4/1)=4.
	if got := route.TopUpAllocationCount([]int{3, 0, 0}); got != 6 {
		t.Fatalf("expected weighted top-up 6, got %d", got)
	}
	if got := route.TopUpAllocationCount([]int{0, 1, 0}); got != 4 {
		t.Fatalf("expected weighted top-up 4, got %d", got)
	}
	if got := route.TopUpAllocationCount([]int{0, 0, 0}); got != 0 {
		t.Fatalf("expected 0 when no shortage, got %d", got)
	}
	if got := legacy.TopUpAllocationCount([]int{2, 0, 1}); got != 9 {
		t.Fatalf("expected legacy top-up 9, got %d", got)
	}
	if got := legacy.TopUpAllocationCount([]int{0, 0}); got != 0 {
		t.Fatalf("expected legacy 0 when no shortage, got %d", got)
	}
}
