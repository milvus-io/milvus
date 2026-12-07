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
	"fmt"
	"testing"

	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
)

func TestRepeatedSplitPreservesSiblingOffsets(t *testing.T) {
	names := []string{"s", "u", "v"}
	table, err := Compile(names, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	for generation := 0; generation < 12; generation++ {
		source := table.LocateByRawOffset(0).LogicalVChannel
		children := [2]string{fmt.Sprintf("left%d", generation), fmt.Sprintf("right%d", generation)}
		modulus, residues, err := table.SplitResidues(source, children)
		if err != nil {
			t.Fatal(err)
		}
		nextNames := make([]string, 0, len(residues))
		infos := make([]*etcdpb.CollectionShardInfo, 0, len(residues))
		for channel, slots := range residues {
			nextNames = append(nextNames, channel)
			infos = append(infos, &etcdpb.CollectionShardInfo{Residues: slots})
		}
		next, err := Compile(nextNames, infos, modulus)
		if err != nil {
			t.Fatal(err)
		}
		for offset := uint64(0); offset < uint64(modulus)*2; offset++ {
			before := table.LocateByRawOffset(offset).LogicalVChannel
			after := next.LocateByHash(uint32(offset)).LogicalVChannel
			if before == source {
				if after != children[0] && after != children[1] {
					t.Fatalf("offset %d moved to %s", offset, after)
				}
			} else if before != after {
				t.Fatalf("sibling offset %d migrated from %s to %s", offset, before, after)
			}
		}
		table = next
	}
}

func TestPreparingTargetsSharePhysicalSource(t *testing.T) {
	source := &etcdpb.CollectionShardInfo{State: etcdpb.ShardState_ShardPreparingSplit}
	left := &etcdpb.CollectionShardInfo{State: etcdpb.ShardState_ShardPreparingTarget, PhysicalWriteVchannel: "s", Residues: []uint32{0}}
	right := &etcdpb.CollectionShardInfo{State: etcdpb.ShardState_ShardPreparingTarget, PhysicalWriteVchannel: "s", Residues: []uint32{2}}
	sibling := &etcdpb.CollectionShardInfo{Residues: []uint32{1, 3}}
	retired := &etcdpb.CollectionShardInfo{State: etcdpb.ShardState_ShardRetired}
	names := []string{"s", "u", "old", "left", "right"}
	infos := []*etcdpb.CollectionShardInfo{source, sibling, retired, left, right}
	table, err := Compile(names, infos, 4)
	if err != nil {
		t.Fatal(err)
	}
	for ordinal, target := range []struct {
		hash uint32
		name string
	}{
		{0, "left"},
		{2, "right"},
	} {
		dst := table.LocateByHash(target.hash)
		if !dst.Preparing() || dst.LogicalVChannel != target.name || dst.PhysicalWriteVChannel != "s" || dst.SplitTargetOrdinal != uint32(ordinal) {
			t.Fatalf("unexpected route %+v", dst)
		}
	}
	if got := table.LocateByRawOffset(1<<35 + 1); got.Preparing() || got.PhysicalWriteVChannel != "u" {
		t.Fatalf("sibling routed to %+v", got)
	}
	right.Residues[0] = 1
	if _, err := Compile(names, infos, 4); err == nil {
		t.Fatal("accepted overlap")
	}
	if got := table.LocateByHash(2).LogicalVChannel; got != "right" {
		t.Fatal("input mutation changed routing")
	}
}

func TestCompileRejectsIncompleteImages(t *testing.T) {
	normal := &etcdpb.CollectionShardInfo{}
	source := &etcdpb.CollectionShardInfo{State: etcdpb.ShardState_ShardPreparingSplit}
	target := &etcdpb.CollectionShardInfo{State: etcdpb.ShardState_ShardPreparingTarget, Residues: []uint32{0}, PhysicalWriteVchannel: "s"}
	cases := []struct {
		channels []string
		infos    []*etcdpb.CollectionShardInfo
		modulus  uint32
	}{
		{},
		{[]string{"s"}, nil, 1},
		{[]string{"s"}, []*etcdpb.CollectionShardInfo{nil}, 1},
		{[]string{"s", "s"}, nil, 0},
		{[]string{"s", "u"}, []*etcdpb.CollectionShardInfo{normal}, 0},
		{[]string{""}, nil, 0},
		{[]string{"s"}, []*etcdpb.CollectionShardInfo{source}, 0},
		{[]string{"s"}, []*etcdpb.CollectionShardInfo{normal}, MaxShardModulus + 1},
		{[]string{"s"}, []*etcdpb.CollectionShardInfo{normal}, 1},
		{[]string{"s"}, []*etcdpb.CollectionShardInfo{{Residues: []uint32{0}}}, 2},
		{[]string{"s"}, []*etcdpb.CollectionShardInfo{{Residues: []uint32{1}}}, 1},
		{[]string{"s"}, []*etcdpb.CollectionShardInfo{{State: 200}}, 1},
		{[]string{"s"}, []*etcdpb.CollectionShardInfo{{State: etcdpb.ShardState_ShardFenced, Residues: []uint32{0}}}, 1},
		{[]string{"s"}, []*etcdpb.CollectionShardInfo{{PhysicalWriteVchannel: "wrong"}}, 1},
		{[]string{"s"}, []*etcdpb.CollectionShardInfo{source}, 1},
		{[]string{"s", "t"}, []*etcdpb.CollectionShardInfo{source, target}, 1},
		{[]string{"t"}, []*etcdpb.CollectionShardInfo{target}, 1},
		{[]string{"s"}, []*etcdpb.CollectionShardInfo{target}, 1},
	}
	for i, c := range cases {
		if _, err := Compile(c.channels, c.infos, c.modulus); err == nil {
			t.Fatalf("accepted invalid routing image %d", i)
		}
	}
}

func TestPartialSplitTargets(t *testing.T) {
	table, err := CompileSplitTargets(4, []uint32{1}, []uint32{3})
	if err != nil {
		t.Fatal(err)
	}
	for hash := uint32(0); hash < 16; hash++ {
		ordinal, ok := table.LocateByHash(hash)
		if ok != (hash%2 == 1) || ok && ordinal != (hash%4)/2 {
			t.Fatalf("hash %d routed to %d (%t)", hash, ordinal, ok)
		}
	}
	for _, tc := range []struct {
		m    uint32
		a, b []uint32
	}{{0, nil, nil}, {4, nil, []uint32{1}}, {MaxShardModulus + 1, []uint32{1}, []uint32{2}}, {3, []uint32{0}, []uint32{0}}, {3, []uint32{0}, []uint32{3}}} {
		if _, err := CompileSplitTargets(tc.m, tc.a, tc.b); err == nil {
			t.Fatal("accepted invalid split plan")
		}
	}
}

func TestSplitExistingResiduesAndLimit(t *testing.T) {
	table, err := Compile([]string{"s", "u"}, []*etcdpb.CollectionShardInfo{{Residues: []uint32{0, 2}}, {Residues: []uint32{1, 3}}}, 4)
	if err != nil {
		t.Fatal(err)
	}
	m, assignments, err := table.SplitResidues("s", [2]string{"t1", "t2"})
	if err != nil || m != 4 || assignments["t1"][0] != 0 || assignments["t2"][0] != 2 {
		t.Fatal(m, assignments, err)
	}
	for _, children := range [][2]string{{"u", "t2"}, {"", "t2"}, {"a", "a"}} {
		if _, _, err = table.SplitResidues("s", children); err == nil {
			t.Fatalf("invalid children %q", children)
		}
	}
	if _, _, err = table.SplitResidues("missing", [2]string{"one", "two"}); err == nil {
		t.Fatal("accepted missing source")
	}
	names := make([]string, MaxShardModulus)
	for i := range names {
		names[i] = fmt.Sprint(i)
	}
	table, err = Compile(names, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = table.SplitResidues("1", [2]string{"one", "two"}); err == nil {
		t.Fatal("exceeded modulus cap")
	}
}
