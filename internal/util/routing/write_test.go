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

func TestWriteRouteWithPreparingShard(t *testing.T) {
	// 1. Patch an unsplit 2-shard collection ("p0_1v0", "p1_1v1") from nil WriteRoute.
	var nilRoute *WriteRoute
	r1, changed, err := nilRoute.WithPreparingShard(
		[]string{"p0_1v0", "p1_1v1"},
		"p0_1v0",
		[2]string{"p2_1v2", "p3_1v3"},
		4,
		[]uint32{0},
		[]uint32{2},
	)
	if err != nil || !changed {
		t.Fatalf("WithPreparingShard failed: changed=%v err=%v", changed, err)
	}
	if r1.Table.LocateByHash(0) != (RouteTarget{LogicalVChannel: "p2_1v2", PhysicalWriteVChannel: "p0_1v0", SplitTargetOrdinal: 0}) ||
		r1.Table.LocateByHash(2) != (RouteTarget{LogicalVChannel: "p3_1v3", PhysicalWriteVChannel: "p0_1v0", SplitTargetOrdinal: 1}) ||
		r1.Table.LocateByHash(1) != (RouteTarget{LogicalVChannel: "p1_1v1", PhysicalWriteVChannel: "p1_1v1"}) ||
		r1.Table.LocateByHash(3) != (RouteTarget{LogicalVChannel: "p1_1v1", PhysicalWriteVChannel: "p1_1v1"}) {
		t.Fatalf("unexpected patched slots: %+v", r1.Table)
	}

	// Idempotent re-application returns changed=false and same pointer.
	same, changed, err := r1.WithPreparingShard(
		[]string{"p0_1v0", "p1_1v1"},
		"p0_1v0",
		[2]string{"p2_1v2", "p3_1v3"},
		4,
		[]uint32{0},
		[]uint32{2},
	)
	if err != nil || changed || same != r1 {
		t.Fatalf("expected idempotent no-op, got changed=%v err=%v", changed, err)
	}

	// 2. Concurrent sibling preparation on the same collection (including modulus doubling 4 -> 8).
	r2, changed, err := r1.WithPreparingShard(
		nil,
		"p1_1v1",
		[2]string{"p4_1v4", "p5_1v5"},
		8,
		[]uint32{1, 3},
		[]uint32{5, 7},
	)
	if err != nil || !changed {
		t.Fatalf("second sibling WithPreparingShard failed: changed=%v err=%v", changed, err)
	}
	if r2.Table.LocateByHash(0) != (RouteTarget{LogicalVChannel: "p2_1v2", PhysicalWriteVChannel: "p0_1v0", SplitTargetOrdinal: 0}) ||
		r2.Table.LocateByHash(4) != (RouteTarget{LogicalVChannel: "p2_1v2", PhysicalWriteVChannel: "p0_1v0", SplitTargetOrdinal: 0}) ||
		r2.Table.LocateByHash(2) != (RouteTarget{LogicalVChannel: "p3_1v3", PhysicalWriteVChannel: "p0_1v0", SplitTargetOrdinal: 1}) ||
		r2.Table.LocateByHash(6) != (RouteTarget{LogicalVChannel: "p3_1v3", PhysicalWriteVChannel: "p0_1v0", SplitTargetOrdinal: 1}) ||
		r2.Table.LocateByHash(1) != (RouteTarget{LogicalVChannel: "p4_1v4", PhysicalWriteVChannel: "p1_1v1", SplitTargetOrdinal: 0}) ||
		r2.Table.LocateByHash(5) != (RouteTarget{LogicalVChannel: "p5_1v5", PhysicalWriteVChannel: "p1_1v1", SplitTargetOrdinal: 1}) {
		t.Fatalf("unexpected concurrent multi-split routing: %+v", r2.Table)
	}

	// 3. Rejection cases: invalid names, same pchannel, bad residues, incompatible modulus, duplicate target, partial/conflicting residues.
	for _, tc := range []struct {
		name   string
		base   *WriteRoute
		legacy []string
		src    string
		tgts   [2]string
		mod    uint32
		r0, r1 []uint32
	}{
		{"empty source", nil, []string{"p0_1v0"}, "", [2]string{"p1_1v1", "p2_1v2"}, 2, []uint32{0}, []uint32{1}},
		{"same physical channel", nil, []string{"p0_1v0"}, "p0_1v0", [2]string{"p1_1v1", "p1_1v2"}, 2, []uint32{0}, []uint32{1}},
		{"bad split targets", nil, []string{"p0_1v0"}, "p0_1v0", [2]string{"p1_1v1", "p2_1v2"}, 0, nil, nil},
		{"empty legacy channels", nil, nil, "p0_1v0", [2]string{"p1_1v1", "p2_1v2"}, 2, []uint32{0}, []uint32{1}},
		{"incompatible modulus", nil, []string{"p0_1v0", "p1_1v1", "p2_1v2"}, "p0_1v0", [2]string{"p3_1v3", "p4_1v4"}, 4, []uint32{0}, []uint32{2}},
		{"duplicate target0", r1, nil, "p1_1v1", [2]string{"p2_1v2", "p4_1v4"}, 4, []uint32{1}, []uint32{3}},
		{"duplicate target1", r1, nil, "p1_1v1", [2]string{"p4_1v4", "p3_1v3"}, 4, []uint32{1}, []uint32{3}},
		{"conflicting owner residue", r1, nil, "p1_1v1", [2]string{"p4_1v4", "p5_1v5"}, 4, []uint32{0}, []uint32{1}},
		{"omitted source residue", r1, nil, "p1_1v1", [2]string{"p4_1v4", "p5_1v5"}, 8, []uint32{1}, []uint32{5}},
	} {
		if _, _, err := tc.base.WithPreparingShard(tc.legacy, tc.src, tc.tgts, tc.mod, tc.r0, tc.r1); err == nil {
			t.Fatalf("expected error for %s", tc.name)
		}
	}
}
