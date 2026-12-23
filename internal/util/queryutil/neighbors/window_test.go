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
	"math"
	"slices"
	"testing"
)

func TestLocateOverlappingWindows(t *testing.T) {
	groups := [][]int64{{10, 20, 40, 90}, {}, {7}}
	got, err := Locate(groups, []int64{40, 20, 40, 99, 7}, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	// 40 sees [20]/[90], while 20 sees [10]/[40].
	want := []Window{
		{true, Position{0, 2}, 1, 4},
		{true, Position{0, 1}, 0, 3},
		{true, Position{0, 2}, 1, 4},
		{},
		{true, Position{2, 0}, 0, 1},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestLocatePreservesCallerOrder(t *testing.T) {
	// Keys already ordered by descending sequence and ascending PK for ties.
	groups := [][]string{{"z"}, {"d", "b", "c", "a"}, {"x"}}
	got, err := Locate(groups, []string{"d", "c", "a"}, math.MaxInt, 1)
	if err != nil {
		t.Fatal(err)
	}
	want := []Window{{true, Position{1, 0}, 0, 2}, {true, Position{1, 2}, 0, 4}, {true, Position{1, 3}, 0, 4}}
	if !slices.Equal(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestLocateBounds(t *testing.T) {
	groups := [][]int64{{8, 5, 2}}
	for _, tc := range []struct{ before, after, start, end int }{
		{0, 0, 1, 2}, {1, 0, 0, 2}, {0, math.MaxInt, 1, 3}, {math.MaxInt, math.MaxInt, 0, 3},
	} {
		got, err := Locate(groups, []int64{5}, tc.before, tc.after)
		want := Window{true, Position{0, 1}, tc.start, tc.end}
		if err != nil || len(got) != 1 || got[0] != want {
			t.Fatalf("%+v: got %+v, %v", tc, got, err)
		}
	}
}

func TestLocateEmptyInput(t *testing.T) {
	got, err := Locate[int64](nil, nil, 1, 1)
	if err != nil || len(got) != 0 {
		t.Fatalf("empty request: %+v, %v", got, err)
	}
	got, err = Locate(nil, []int64{0}, 1, 1)
	if err != nil || !slices.Equal(got, []Window{{}}) {
		t.Fatalf("missing anchor: %+v, %v", got, err)
	}
}

func TestLocateRejectsInvalidInput(t *testing.T) {
	for _, tc := range []struct {
		groups        [][]int64
		before, after int
	}{
		{nil, -1, 0}, {nil, 0, -1}, {[][]int64{{1, 2, 2}}, 1, 1}, {[][]int64{{1, 2}, {2}}, 1, 1},
	} {
		got, err := Locate(tc.groups, []int64{1, 2}, tc.before, tc.after)
		if err == nil || got != nil {
			t.Fatalf("expected atomic failure for %+v, got %+v, %v", tc, got, err)
		}
	}
}
