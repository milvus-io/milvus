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

import "testing"

func TestSeekStrictTuple(t *testing.T) {
	group := []SeekKey{{Field: "topic", Value: -2}}
	keys := []SeekKey{{Field: "ts", Value: 8, Desc: true}, {Field: "id", Value: 3}}
	for _, tc := range []struct {
		before      bool
		expr, order string
	}{
		{true, "(active or pinned) and (topic == -2 and (ts > 8 or (ts == 8 and (id < 3))))", "ts:asc,id:desc"},
		{false, "(active or pinned) and (topic == -2 and (ts < 8 or (ts == 8 and (id > 3))))", "ts:desc,id:asc"},
	} {
		expr, order, err := Seek("active or pinned", group, keys, tc.before)
		if err != nil || expr != tc.expr || order != tc.order {
			t.Fatalf("before %v: %q %q %v", tc.before, expr, order, err)
		}
	}
	for _, invalid := range [][]SeekKey{nil, {{Field: "id:desc"}}, {{Field: "x or y"}}, {keys[0], keys[0]}} {
		if _, _, err := Seek("", group, invalid, false); err != ErrInvalid {
			t.Fatalf("accepted %v", invalid)
		}
	}
}

func TestSeekBoundTuple(t *testing.T) {
	group := []SeekKey{{Field: "tenant", Value: 7}, {Field: "topic", Parameter: "g"}}
	keys := []SeekKey{{Field: "stamp", Parameter: "s"}, {Field: "id", Parameter: "pk"}}
	expr, order, err := Seek("", group, keys, true)
	if err != nil || expr != "tenant == 7 and topic == {g} and (stamp < {s} or (stamp == {s} and (id < {pk})))" || order != "stamp:desc,id:desc" {
		t.Fatalf("unexpected seek: %q %q %v", expr, order, err)
	}
	for _, bad := range [][]SeekKey{nil, {group[0], group[0]}, {group[0], keys[0]}, {group[0], {Field: "bad name"}}} {
		if _, _, err := Seek("", bad, keys, false); err != ErrInvalid {
			t.Fatalf("accepted group %v", bad)
		}
	}
	keys[0].Parameter = "bad} or true"
	if _, _, err := Seek("", group, keys, false); err != ErrInvalid {
		t.Fatal("invalid binding accepted")
	}
}
