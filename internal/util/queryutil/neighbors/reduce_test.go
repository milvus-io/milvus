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

package neighbors

import (
	"cmp"
	"errors"
	"math"
	"math/rand"
	"reflect"
	"slices"
	"testing"
)

type row = Candidate[int64, int]
type source = Source[int64, int]
type partial = Partial[int64, int]

func order(a, b row) int {
	if d := cmp.Compare(a.Key, b.Key); d != 0 {
		return d
	}
	return cmp.Compare(a.ID, b.ID)
}

func TestReduceAssemblesSharedRows(t *testing.T) {
	a, b, c, d := row{10, "A", 1}, row{20, "A", 2}, row{40, "A", 2}, row{90, "A", 4}
	sources := map[int64]source{
		20: {b, []partial{{[]row{a}, []row{d}}, {nil, []row{c, d}}}},
		40: {c, []partial{{[]row{b, a}, nil}, {[]row{b}, []row{d}}}},
		7:  {row{7, "B", 1}, nil},
	}
	want := Result[int64]{
		Rows: []int64{10, 20, 90, 40},
		Slots: []Slot[int64]{
			{40, true, []int{0, 1}, []int{2}},
			{20, true, []int{0}, []int{3, 2}},
			{ID: 99},
			{40, true, []int{0, 1}, []int{2}},
			{7, true, []int{}, []int{}},
		},
	}
	calls := 0
	got, err := Reduce([]int64{40, 20, 99, 40, 7}, sources, 2, 2, Limits{5, 2, 20, 8, 100}, order, func(r Result[int64]) (int, error) {
		calls++
		if !reflect.DeepEqual(r, want) {
			t.Fatalf("unexpected envelope: %+v", r)
		}
		return 100, nil
	})
	if err != nil || calls != 1 {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
	got.Slots[0].Before[0] = 42
	if got.Slots[3].Before[0] != 0 {
		t.Fatal("duplicate slots alias")
	}
}

func TestReduceRejectsInvalidRuns(t *testing.T) {
	a := row{2, "A", 2}
	b := row{1, "A", 1}
	for name, run := range map[string][]row{
		"wrong group":            {{1, "B", 1}},
		"self":                   {a},
		"wrong side":             {{3, "A", 3}},
		"not nearest first":      {{0, "A", 0}, b},
		"duplicate within shard": {b, b},
		"too many":               {b, {0, "A", 0}, {-1, "A", -1}},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := Reduce([]int64{2}, map[int64]source{2: {a, []partial{{Before: run}}}}, 2, 0, Limits{1, 2, 2, 3, 100}, order, func(Result[int64]) (int, error) { t.Fatal("unexpected size check"); return 0, nil })
			if got != nil || !errors.Is(err, ErrInvalid) {
				t.Fatalf("got %+v, %v", got, err)
			}
		})
	}
}

func TestReduceBudgets(t *testing.T) {
	l := Limits{2, 2, 4, 1, 9}
	for _, tc := range []struct {
		n, b, a int
		want    error
	}{
		{2, 1, 1, nil}, {3, 0, 0, ErrLimit}, {1, 3, 0, ErrLimit}, {2, 2, 1, ErrLimit}, {1, 0, -1, ErrInvalid},
	} {
		if err := l.CheckRequest(tc.n, tc.b, tc.a); err != tc.want {
			t.Fatalf("%+v: %v", tc, err)
		}
	}
	huge := Limits{math.MaxInt, math.MaxInt, math.MaxInt, 0, 0}
	if huge.CheckRequest(1, math.MaxInt, 1) != ErrLimit || huge.CheckRequest(math.MaxInt, 2, 0) != ErrLimit {
		t.Fatal("overflow accepted")
	}
	src := map[int64]source{2: {row{2, "A", 2}, []partial{{After: []row{{3, "A", 3}}}}}}
	failure := errors.New("projection failed")
	for _, tc := range []struct {
		candidates, size int
		measureErr, want error
	}{
		{0, 9, nil, ErrLimit}, {1, 10, nil, ErrLimit}, {1, -1, nil, ErrInvalid}, {1, 9, failure, failure},
	} {
		l.MaxCandidates = tc.candidates
		got, err := Reduce([]int64{2, 2}, src, 0, 1, l, order, func(Result[int64]) (int, error) { return tc.size, tc.measureErr })
		if got != nil || err != tc.want {
			t.Fatalf("%+v: got %+v, %v", tc, got, err)
		}
	}
}

func TestReduceMatchesFullSort(t *testing.T) {
	rng := rand.New(rand.NewSource(57139))
	for trial := 0; trial < 300; trial++ {
		rows := make([]row, 1+rng.Intn(80))
		for i := range rows {
			rows[i] = row{int64(i), "g", rng.Intn(8)}
		}
		compare := order
		if trial%2 != 0 {
			compare = func(a, b row) int { return order(b, a) }
		}
		slices.SortFunc(rows, compare)
		i := rng.Intn(len(rows))
		a := rows[i]
		before, after := rng.Intn(8), rng.Intn(8)
		shards := make([]partial, 1+rng.Intn(9))
		// Independently truncate each shard before the global merge.
		for j, r := range rows {
			s := &shards[rng.Intn(len(shards))]
			if j < i {
				s.Before = append(s.Before, r)
			}
			if j > i {
				s.After = append(s.After, r)
			}
		}
		for j := range shards {
			s := &shards[j]
			slices.Reverse(s.Before)
			s.Before = s.Before[:min(before, len(s.Before))]
			s.After = s.After[:min(after, len(s.After))]
		}
		got, err := Reduce([]int64{a.ID}, map[int64]source{a.ID: {a, shards}}, before, after, Limits{1, 7, 14, 80, 1000}, compare, func(Result[int64]) (int, error) { return 0, nil })
		if err != nil {
			t.Fatalf("trial %d: %v", trial, err)
		}
		check := func(refs []int, want []row) {
			t.Helper()
			if len(refs) != len(want) {
				t.Fatalf("trial %d: %v vs %v", trial, refs, want)
			}
			for j, ref := range refs {
				if got.Rows[ref] != want[j].ID {
					t.Fatalf("trial %d: %+v vs %v", trial, got, want)
				}
			}
		}
		check(got.Slots[0].Before, rows[max(0, i-before):i])
		check(got.Slots[0].After, rows[i+1:min(len(rows), i+1+after)])
	}
}
