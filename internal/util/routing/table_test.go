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
	"math"
	"strings"
	"testing"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestRepeatedSplitPreservesSiblingHashes(t *testing.T) {
	names := []string{"s", "u", "v"}
	table, err := Compile(names, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	for generation := 0; generation < 12; generation++ {
		source := table.LocateByHash(0).LogicalVChannel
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
		for hash := uint32(0); hash < modulus*2; hash++ {
			before := table.LocateByHash(hash).LogicalVChannel
			after := next.LocateByHash(hash).LogicalVChannel
			if before == source {
				if after != children[0] && after != children[1] {
					t.Fatalf("hash %d moved to %s", hash, after)
				}
			} else if before != after {
				t.Fatalf("sibling hash %d migrated from %s to %s", hash, before, after)
			}
		}
		table = next
	}
}

func TestPreparingTargetsSharePhysicalSource(t *testing.T) {
	source := &etcdpb.CollectionShardInfo{State: etcdpb.ShardState_ShardSplitSourcePreparing}
	left := &etcdpb.CollectionShardInfo{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}}
	right := &etcdpb.CollectionShardInfo{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{2}}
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
	if got := table.LocateByHash(3); got.Preparing() || got.PhysicalWriteVChannel != "u" {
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
	source := &etcdpb.CollectionShardInfo{State: etcdpb.ShardState_ShardSplitSourcePreparing}
	target := &etcdpb.CollectionShardInfo{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}}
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
		{[]string{"s1", "s2"}, []*etcdpb.CollectionShardInfo{source, source}, 2},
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
		if _, _, err = table.SplitResidues("s", children); !errors.Is(err, merr.ErrServiceInternal) || merr.GetErrorType(err) != merr.SystemError {
			t.Fatalf("invalid children %q: got %v", children, err)
		}
	}
	if _, _, err = table.SplitResidues("missing", [2]string{"one", "two"}); !errors.Is(err, merr.ErrServiceInternal) || merr.GetErrorType(err) != merr.SystemError {
		t.Fatalf("accepted missing source or wrong error class: %v", err)
	}
	withTombstones, err := Compile(
		[]string{"old-fenced", "old-retired", "s", "u"},
		[]*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardFenced},
			{State: etcdpb.ShardState_ShardRetired},
			{Residues: []uint32{0, 2}},
			{Residues: []uint32{1, 3}},
		},
		4,
	)
	if err != nil {
		t.Fatal(err)
	}
	for _, children := range [][2]string{{"old-fenced", "t2"}, {"t1", "old-retired"}} {
		if _, _, err = withTombstones.SplitResidues("s", children); !errors.Is(err, merr.ErrServiceInternal) || merr.GetErrorType(err) != merr.SystemError {
			t.Fatalf("accepted fenced/retired channel reuse %q: got %v", children, err)
		}
	}
	names := make([]string, MaxShardModulus)
	for i := range names {
		names[i] = fmt.Sprint(i)
	}
	table, err = Compile(names, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = table.SplitResidues("1", [2]string{"one", "two"}); !errors.Is(err, merr.ErrServiceResourceInsufficient) || merr.GetErrorType(err) != merr.SystemError {
		t.Fatalf("exceeded modulus cap or wrong error class: %v", err)
	}
}

func TestSplitResiduesRejectsPreparingTable(t *testing.T) {
	names := []string{"s", "u", "left", "right"}
	infos := []*etcdpb.CollectionShardInfo{
		{State: etcdpb.ShardState_ShardSplitSourcePreparing},
		{Residues: []uint32{1, 3}},
		{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}},
		{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{2}},
	}
	table, err := Compile(names, infos, 4)
	if err != nil {
		t.Fatal(err)
	}
	for _, source := range []string{"left", "right", "u", "s"} {
		if _, _, err := table.SplitResidues(source, [2]string{"c0", "c1"}); !errors.Is(err, merr.ErrServiceInternal) || merr.GetErrorType(err) != merr.SystemError {
			t.Fatalf("expected SplitResidues(%q) to reject preparing table with SystemError, got %v", source, err)
		}
	}
}

func TestDerivedPublishedTopologyAndTransitions(t *testing.T) {
	vcs := []string{"p0_10v0", "p1_10v1"}
	pcs := []string{"p0", "p1"}
	if got := PublishedReadVChannels(vcs, nil); len(got) != 2 || got[0] != "p0_10v0" || got[1] != "p1_10v1" {
		t.Fatalf("unexpected initial read channels %v", got)
	}
	if got := PublishedReadShardEpoch(nil); got != 0 {
		t.Fatalf("unexpected initial epoch %d", got)
	}
	nextIdx, err := NextVChannelIndex(vcs)
	if err != nil || nextIdx != 2 {
		t.Fatalf("NextVChannelIndex=(%d,%v), want (2,nil)", nextIdx, err)
	}

	vcs1, pcs1, infos1, mod1, changed, err := ApplyPrepare(vcs, pcs, []*etcdpb.CollectionShardInfo{{LastTruncateTimeTick: 42}, {}}, 0, "p0_10v0", [2]string{"p2_10v2", "p3_10v3"})
	if err != nil || !changed || mod1 != 4 {
		t.Fatalf("ApplyPrepare failed: changed=%v mod=%d err=%v", changed, mod1, err)
	}
	if got := PublishedReadVChannels(vcs1, infos1); len(got) != 2 || got[0] != "p0_10v0" || got[1] != "p1_10v1" {
		t.Fatalf("prepare must keep source in read topology, got %v", got)
	}
	if got := PublishedReadShardEpoch(infos1); got != 0 {
		t.Fatalf("prepare must keep epoch 0, got %d", got)
	}
	if infos1[2].GetLastTruncateTimeTick() != 42 || infos1[3].GetLastTruncateTimeTick() != 42 {
		t.Fatalf("preparing targets did not inherit truncate timetick: %+v %+v", infos1[2], infos1[3])
	}
	// Idempotent Prepare replay.
	_, _, _, _, changed, err = ApplyPrepare(vcs1, pcs1, infos1, mod1, "p0_10v0", [2]string{"p2_10v2", "p3_10v3"})
	if err != nil || changed {
		t.Fatalf("expected idempotent ApplyPrepare replay, got changed=%v err=%v", changed, err)
	}

	// Switch transitions source to Fenced and targets to Normal.
	infos2, changed, err := ApplySwitch(vcs1, infos1, mod1, "p0_10v0", [2]string{"p2_10v2", "p3_10v3"})
	if err != nil || !changed {
		t.Fatalf("ApplySwitch failed: changed=%v err=%v", changed, err)
	}
	if got := PublishedReadVChannels(vcs1, infos2); len(got) != 3 || got[0] != "p1_10v1" || got[1] != "p2_10v2" || got[2] != "p3_10v3" {
		t.Fatalf("switch must replace source with targets, got %v", got)
	}
	if got := PublishedReadShardEpoch(infos2); got != 1 {
		t.Fatalf("switch must advance epoch to 1, got %d", got)
	}
	// Idempotent Switch replay (both Fenced and Retired).
	_, changed, err = ApplySwitch(vcs1, infos2, mod1, "p0_10v0", [2]string{"p2_10v2", "p3_10v3"})
	if err != nil || changed {
		t.Fatalf("expected idempotent ApplySwitch replay, got changed=%v err=%v", changed, err)
	}
	infos2[0].State = etcdpb.ShardState_ShardRetired
	if got := PublishedReadShardEpoch(infos2); got != 1 {
		t.Fatalf("retire must preserve epoch 1, got %d", got)
	}
	nextIdx, err = NextVChannelIndex(vcs1)
	if err != nil || nextIdx != 4 {
		t.Fatalf("NextVChannelIndex after split=(%d,%v), want (4,nil)", nextIdx, err)
	}

	// Reject malformed inputs.
	if _, err := NextVChannelIndex([]string{"bad"}); err == nil {
		t.Fatal("expected invalid vchannel error")
	}
	if _, _, _, _, _, err := ApplyPrepare(vcs, []string{"p0"}, nil, 0, "p0_10v0", [2]string{"p2_10v2", "p3_10v3"}); err == nil {
		t.Fatal("expected channel count mismatch error")
	}
	if _, _, _, _, _, err := ApplyPrepare(vcs, pcs, nil, 0, "p0_10v0", [2]string{"p2_10v2", "p2_10v3"}); err == nil {
		t.Fatal("expected same-pchannel target rejection")
	}
	if _, _, _, _, _, err := ApplyPrepare(vcs, pcs, nil, 0, "p0_10v0", [2]string{"p1_10v2", "p2_10v3"}); err == nil {
		t.Fatal("expected overlapping existing-pchannel target rejection")
	}
	if _, _, err := ApplySwitch(vcs, nil, 0, "p0_10v0", [2]string{"p2_10v2", "p3_10v3"}); err == nil {
		t.Fatal("expected uninitialized switch rejection")
	}
}

// Reference digests match Milvus native rescores/Murmur3.c (x86_32,
// little-endian int64, seed 0, 0x7fffffff mask) and IEEE CRC-32 (zlib crc32)
// over the first 100 UTF-8 bytes.
func TestNativePKHashVectorsAndResidueRouting(t *testing.T) {
	intVectors := []struct {
		pk   int64
		want uint32
	}{
		{0, 1669671676},
		{1, 1392991556},
		{-1, 1651860712},
		{42, 1871679806},
		{-123456789, 1466770636},
		{math.MinInt64, 1366273829},
		{math.MaxInt64, 40977599},
	}
	strVectors := []struct {
		pk   string
		want uint32
	}{
		{"", 0},
		{"a", 3904355907},
		{"雪", 4257491738},
		{strings.Repeat("x", 100) + "A", 1577999759},
		{strings.Repeat("x", 100) + "B", 1577999759},
	}

	var hashes []uint32
	for _, tc := range intVectors {
		got, err := typeutil.Hash32Int64(tc.pk)
		if err != nil || got != tc.want {
			t.Fatalf("int64 PK %d: got (%d, %v), want %d", tc.pk, got, err, tc.want)
		}
		hashes = append(hashes, got)
	}
	for _, tc := range strVectors {
		got := typeutil.HashString2Uint32(tc.pk)
		if got != tc.want {
			t.Fatalf("string PK %q: got %d, want %d", tc.pk, got, tc.want)
		}
		hashes = append(hashes, got)
	}

	table, err := Compile([]string{"s", "u"}, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	for step, split := range []struct {
		source   string
		children [2]string
	}{
		{"s", [2]string{"t1", "t2"}},
		{"t1", [2]string{"t3", "t4"}},
	} {
		modulus, residues, err := table.SplitResidues(split.source, split.children)
		if err != nil {
			t.Fatalf("step %d: %v", step, err)
		}
		workerTargets, err := CompileSplitTargets(modulus, residues[split.children[0]], residues[split.children[1]])
		if err != nil {
			t.Fatalf("step %d worker targets: %v", step, err)
		}
		nextNames := make([]string, 0, len(residues))
		nextInfos := make([]*etcdpb.CollectionShardInfo, 0, len(residues))
		for ch, slots := range residues {
			nextNames = append(nextNames, ch)
			nextInfos = append(nextInfos, &etcdpb.CollectionShardInfo{Residues: slots})
		}
		nextTable, err := Compile(nextNames, nextInfos, modulus)
		if err != nil {
			t.Fatalf("step %d compile: %v", step, err)
		}
		for _, h := range hashes {
			before := table.LocateByHash(h).LogicalVChannel
			after := nextTable.LocateByHash(h).LogicalVChannel
			ordinal, inSplit := workerTargets.LocateByHash(h)
			if before == split.source {
				if !inSplit || split.children[ordinal] != after {
					t.Fatalf("step %d hash %d: table=%s worker=(%d,%v)", step, h, after, ordinal, inSplit)
				}
			} else if inSplit || after != before {
				t.Fatalf("step %d sibling hash %d: before=%s after=%s inSplit=%v", step, h, before, after, inSplit)
			}
		}
		table = nextTable
	}
}

func TestWriteRouteHashBucketsAndIndexes(t *testing.T) {
	legacy := []string{"c0", "c1", "c2"}
	var nilRoute *WriteRoute
	if got := nilRoute.TargetCount(legacy); got != 3 {
		t.Fatalf("nil TargetCount=%d, want 3", got)
	}
	if got := nilRoute.TargetForOffset(5, len(legacy)); got != 2 {
		t.Fatalf("nil TargetForOffset=%d, want 2", got)
	}
	if got := nilRoute.ChannelNames(legacy); len(got) != 3 || got[1] != "c1" {
		t.Fatalf("nil ChannelNames=%v", got)
	}
	if got := nilRoute.Target("c1"); got.LogicalVChannel != "c1" || got.PhysicalWriteVChannel != "c1" {
		t.Fatalf("nil Target=%+v", got)
	}
	intIDs := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4}}}}
	nilBuckets, err := nilRoute.hashBuckets(intIDs, legacy)
	if err != nil {
		t.Fatal(err)
	}
	nilIdx, err := nilRoute.HashIndexes(intIDs, legacy)
	if err != nil || len(nilIdx) != len(nilBuckets) {
		t.Fatalf("nil HashIndexes=(%v,%v)", nilIdx, err)
	}
	for i := range nilBuckets {
		if nilBuckets[i] != nilIdx[i] {
			t.Fatalf("nil bucket %d != idx %d at %d", nilBuckets[i], nilIdx[i], i)
		}
	}

	table, err := Compile(
		[]string{"s", "u", "t1", "t2"},
		[]*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardSplitSourcePreparing},
			{Residues: []uint32{1, 3}},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{2}},
		},
		4,
	)
	if err != nil {
		t.Fatal(err)
	}
	route := NewWriteRoute(table)
	if got := route.TargetCount(legacy); got != 3 {
		t.Fatalf("split TargetCount=%d, want 3", got)
	}
	if got := route.TopUpAllocationCount([]int{math.MaxInt32, math.MaxInt32, math.MaxInt32}); got != math.MaxUint32 {
		t.Fatalf("expected MaxUint32 clamp, got %d", got)
	}
	if got := nilRoute.TopUpAllocationCount([]int{math.MaxInt32, math.MaxInt32}); got != math.MaxUint32 {
		t.Fatalf("expected legacy MaxUint32 clamp, got %d", got)
	}
	for _, ids := range []*schemapb.IDs{
		intIDs,
		{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"alpha", "beta", "gamma", "delta"}}}},
	} {
		buckets, err := route.hashBuckets(ids, legacy)
		if err != nil {
			t.Fatal(err)
		}
		indexes, err := route.HashIndexes(ids, legacy)
		if err != nil {
			t.Fatal(err)
		}
		for i, b := range buckets {
			if b >= 4 {
				t.Fatalf("bucket %d out of modulus range", b)
			}
			if want := uint32(route.Table.slots[b] - 1); indexes[i] != want {
				t.Fatalf("index[%d]=%d, want %d for bucket %d", i, indexes[i], want, b)
			}
		}
	}
	if _, err := route.hashBuckets(&schemapb.IDs{}, legacy); !errors.Is(err, merr.ErrServiceInternal) {
		t.Fatalf("expected ErrServiceInternal on empty IDs, got %v", err)
	}
	if _, err := route.HashIndexes(&schemapb.IDs{}, legacy); !errors.Is(err, merr.ErrServiceInternal) {
		t.Fatalf("expected ErrServiceInternal on empty IDs, got %v", err)
	}
}

func TestActiveDDLChannelsAndFlushableVChannels(t *testing.T) {
	channels := []string{"norm", "src_prep", "tgt_prep", "fenced", "retired"}
	infos := []*etcdpb.CollectionShardInfo{
		{State: etcdpb.ShardState_ShardNormal},
		{State: etcdpb.ShardState_ShardSplitSourcePreparing},
		{State: etcdpb.ShardState_ShardSplitTargetPreparing},
		{State: etcdpb.ShardState_ShardFenced},
		{State: etcdpb.ShardState_ShardRetired},
	}

	if got := ActiveDDLChannels(channels, nil); strings.Join(got, ",") != strings.Join(channels, ",") {
		t.Fatalf("ActiveDDLChannels(nil)=%v, want %v", got, channels)
	}
	if got := ActiveDDLChannels(channels, infos); strings.Join(got, ",") != "norm,src_prep,tgt_prep,fenced" {
		t.Fatalf("ActiveDDLChannels=%v", got)
	}
	if got := FlushableVChannels(channels, nil); strings.Join(got, ",") != strings.Join(channels, ",") {
		t.Fatalf("FlushableVChannels(nil)=%v, want %v", got, channels)
	}
	if got := FlushableVChannels(channels, infos); strings.Join(got, ",") != "norm,src_prep,fenced" {
		t.Fatalf("FlushableVChannels=%v", got)
	}
}

func TestSplitSourceVChannelInApplyAndCompile(t *testing.T) {
	// ApplyPrepare records SplitSourceVchannel on preparing targets, and ApplySwitch clears it.
	vcs, pcs, infos, mod, changed, err := ApplyPrepare(
		[]string{"p0_1v0", "p1_1v1"},
		[]string{"p0", "p1"},
		nil, 0,
		"p0_1v0", [2]string{"p2_1v2", "p3_1v3"},
	)
	if err != nil || !changed || mod != 4 {
		t.Fatalf("ApplyPrepare failed: changed=%v mod=%d err=%v", changed, mod, err)
	}
	if infos[2].GetSplitSourceVchannel() != "p0_1v0" || infos[3].GetSplitSourceVchannel() != "p0_1v0" {
		t.Fatalf("expected SplitSourceVchannel=p0_1v0 on preparing targets, got %q, %q",
			infos[2].GetSplitSourceVchannel(), infos[3].GetSplitSourceVchannel())
	}
	switched, changed, err := ApplySwitch(vcs, infos, mod, "p0_1v0", [2]string{"p2_1v2", "p3_1v3"})
	if err != nil || !changed {
		t.Fatalf("ApplySwitch failed: changed=%v err=%v", changed, err)
	}
	if switched[2].GetSplitSourceVchannel() != "" || switched[3].GetSplitSourceVchannel() != "" {
		t.Fatalf("expected SplitSourceVchannel cleared after switch, got %q, %q",
			switched[2].GetSplitSourceVchannel(), switched[3].GetSplitSourceVchannel())
	}
	_ = pcs

	// Compile supports multiple concurrent preparing sources when SplitSourceVchannel is explicit.
	multiTable, err := Compile(
		[]string{"s0", "s1", "t0a", "t0b", "t1a", "t1b"},
		[]*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardSplitSourcePreparing},
			{State: etcdpb.ShardState_ShardSplitSourcePreparing},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}, SplitSourceVchannel: "s0"},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{2}, SplitSourceVchannel: "s0"},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{1}, SplitSourceVchannel: "s1"},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{3}, SplitSourceVchannel: "s1"},
		},
		4,
	)
	if err != nil {
		t.Fatalf("Compile multi-source failed: %v", err)
	}
	if got := multiTable.LocateByHash(0); got != (RouteTarget{LogicalVChannel: "t0a", PhysicalWriteVChannel: "s0", SplitTargetOrdinal: 0}) {
		t.Fatalf("bucket 0 = %+v", got)
	}
	if got := multiTable.LocateByHash(2); got != (RouteTarget{LogicalVChannel: "t0b", PhysicalWriteVChannel: "s0", SplitTargetOrdinal: 1}) {
		t.Fatalf("bucket 2 = %+v", got)
	}
	if got := multiTable.LocateByHash(1); got != (RouteTarget{LogicalVChannel: "t1a", PhysicalWriteVChannel: "s1", SplitTargetOrdinal: 0}) {
		t.Fatalf("bucket 1 = %+v", got)
	}
	if got := multiTable.LocateByHash(3); got != (RouteTarget{LogicalVChannel: "t1b", PhysicalWriteVChannel: "s1", SplitTargetOrdinal: 1}) {
		t.Fatalf("bucket 3 = %+v", got)
	}

	// Missing SplitSourceVchannel with >1 preparing sources is rejected.
	_, err = Compile(
		[]string{"s0", "s1", "t0a", "t0b", "t1a", "t1b"},
		[]*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardSplitSourcePreparing},
			{State: etcdpb.ShardState_ShardSplitSourcePreparing},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{2}},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{1}, SplitSourceVchannel: "s1"},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{3}, SplitSourceVchannel: "s1"},
		},
		4,
	)
	if !errors.Is(err, merr.ErrDataIntegrity) {
		t.Fatalf("expected ErrDataIntegrity when SplitSourceVchannel omitted with 2 sources, got %v", err)
	}

	// Mismatched SplitSourceVchannel pointing to non-preparing shard is rejected.
	_, err = Compile(
		[]string{"s0", "u", "t0a", "t0b"},
		[]*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardSplitSourcePreparing},
			{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{1, 3}},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}, SplitSourceVchannel: "u"},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{2}, SplitSourceVchannel: "s0"},
		},
		4,
	)
	if !errors.Is(err, merr.ErrDataIntegrity) {
		t.Fatalf("expected ErrDataIntegrity on invalid SplitSourceVchannel, got %v", err)
	}
}
