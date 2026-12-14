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

package coverage

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
)

func fixture(t *testing.T) *collector {
	t.Helper()
	root := t.TempDir()
	for _, dir := range []string{"requests", "runs", "cpp"} {
		if err := os.Mkdir(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	write := func(name string) func(string) error {
		return func(dir string) error { return os.WriteFile(filepath.Join(dir, name), []byte("go data"), 0o600) }
	}
	return &collector{
		root:          root,
		binarySHA256:  strings.Repeat("a", 64),
		writeMeta:     write("covmeta.test"),
		writeCounters: write("covcounters.test"),
		dump: func() error {
			if err := os.WriteFile(filepath.Join(root, "cpp", "probe.gcda"), []byte("native data"), 0o600); err != nil {
				t.Fatal(err)
			}
			return nil
		},
	}
}

func requestSnapshot(t *testing.T, c *collector, id string) string {
	t.Helper()
	request := filepath.Join(c.root, "requests", id)
	if err := os.WriteFile(request, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	c.handle(t.Context(), id)
	if _, err := os.Stat(request); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("request not consumed: %v", err)
	}
	return filepath.Join(c.root, "runs", id)
}

func TestSnapshotPreservesRawDataAndRejectsReuse(t *testing.T) {
	c := fixture(t)
	id := strings.Repeat("a", 32)
	run := requestSnapshot(t, c, id)
	for _, name := range []string{"done.json", "go/covmeta.test", "go/covcounters.test", "cpp/probe.gcda"} {
		if _, err := os.Stat(filepath.Join(run, name)); err != nil {
			t.Fatal(err)
		}
	}
	rawManifest, err := os.ReadFile(filepath.Join(run, "done.json"))
	if err != nil {
		t.Fatal(err)
	}
	var manifest struct {
		BinarySHA256 string `json:"binary_sha256"`
		GCDAFiles    int    `json:"gcda_files"`
	}
	if err := json.Unmarshal(rawManifest, &manifest); err != nil {
		t.Fatal(err)
	}
	if manifest.BinarySHA256 != c.binarySHA256 {
		t.Fatalf("manifest binary_sha256 = %q, want %q", manifest.BinarySHA256, c.binarySHA256)
	}
	if manifest.GCDAFiles != 1 {
		t.Fatalf("manifest gcda_files = %d, want 1", manifest.GCDAFiles)
	}
	c.dump = func() error { t.Fatal("duplicate request dumped counters again"); return nil }
	requestSnapshot(t, c, id)
	if _, err := os.Stat(filepath.Join(run, "error")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("duplicate request changed existing result: %v", err)
	}
	// The accumulator belongs to the process, not to an individual snapshot.
	if _, err := os.Stat(filepath.Join(c.root, "cpp", "probe.gcda")); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotFailuresNeverPublishCompletion(t *testing.T) {
	for _, tc := range []struct {
		name    string
		prepare func(*collector)
		want    string
	}{
		{"Go metadata", func(c *collector) { c.writeMeta = func(string) error { return os.ErrPermission } }, "Go metadata"},
		{"Go counters", func(c *collector) { c.writeCounters = func(string) error { return os.ErrPermission } }, "Go counters"},
		{"missing native counters", func(c *collector) { c.dump = func() error { return nil } }, "no .gcda files"},
		{"native dump error", func(c *collector) {
			c.dump = func() error {
				if err := os.WriteFile(filepath.Join(c.root, "gcov-errors.log"), []byte("profiling: permission denied"), 0o600); err != nil {
					t.Fatal(err)
				}
				return nil
			}
		}, "gcov dump failed"},
		{"copy error", func(c *collector) {
			original := c.dump
			c.dump = func() error {
				if err := original(); err != nil {
					return err
				}
				// Block creation of the destination directory.
				if err := os.WriteFile(filepath.Join(c.root, "runs", strings.Repeat("b", 32), "cpp"), nil, 0o600); err != nil {
					t.Fatal(err)
				}
				return nil
			}
		}, "C++ counters"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := fixture(t)
			tc.prepare(c)
			run := requestSnapshot(t, c, strings.Repeat("b", 32))
			data, err := os.ReadFile(filepath.Join(run, "error"))
			if err != nil || !strings.Contains(string(data), tc.want) {
				t.Fatalf("failure marker: %q, %v; want %q", data, err, tc.want)
			}
			if _, err := os.Stat(filepath.Join(run, "done.json")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("failed snapshot published completion: %v", err)
			}
		})
	}
}

func TestNativeFailureIsSticky(t *testing.T) {
	c := fixture(t)
	c.dump = func() error {
		if err := os.WriteFile(filepath.Join(c.root, "gcov-errors.log"), []byte("write failed"), 0o600); err != nil {
			t.Fatal(err)
		}
		return nil
	}
	requestSnapshot(t, c, strings.Repeat("c", 32))
	c.dump = func() error { t.Fatal("native dump retried after losing an interval"); return nil }
	run := requestSnapshot(t, c, strings.Repeat("d", 32))
	if _, err := os.Stat(filepath.Join(run, "error")); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotRejectsStaleNativeCounters(t *testing.T) {
	for _, tc := range []struct {
		name string
		dump func(*collector) func() error
		want string
	}{
		{"unchanged", func(*collector) func() error { return func() error { return nil } }, "did not rewrite"},
		{"missing", func(c *collector) func() error {
			return func() error { return os.Remove(filepath.Join(c.root, "cpp", "probe.gcda")) }
		}, "fewer .gcda"},
		{"flush failure", func(*collector) func() error {
			return func() error { return os.ErrPermission }
		}, "gcov dump"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := fixture(t)
			requestSnapshot(t, c, strings.Repeat("1", 32))
			c.dump = tc.dump(c)
			run := requestSnapshot(t, c, strings.Repeat("2", 32))
			failure, err := os.ReadFile(filepath.Join(run, "error"))
			if err != nil || !strings.Contains(string(failure), tc.want) {
				t.Fatalf("failure marker: %q, %v; want %q", failure, err, tc.want)
			}
			if _, err := os.Stat(filepath.Join(run, "done.json")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("failed snapshot published completion: %v", err)
			}
			c.dump = func() error { t.Fatal("native dump retried after losing an interval"); return nil }
			requestSnapshot(t, c, strings.Repeat("3", 32))
		})
	}
}

func TestSnapshotIDs(t *testing.T) {
	for _, id := range []string{"", "../escape", strings.Repeat("A", 32), strings.Repeat("g", 32), strings.Repeat("a", 31)} {
		if validID(id) {
			t.Errorf("accepted invalid ID %q", id)
		}
	}
	if !validID("0123456789abcdef0123456789abcdef") {
		t.Fatal("rejected valid ID")
	}
}

func TestStartRejectsConflictingOrStaleOutput(t *testing.T) {
	for _, name := range []string{"relative", "prefix", "strip", "stale"} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			for _, key := range []string{"GCOV_PREFIX", "GCOV_PREFIX_STRIP", "GCOV_ERROR_FILE"} {
				t.Setenv(key, "")
			}
			switch name {
			case "relative":
				root = "relative"
			case "prefix":
				t.Setenv("GCOV_PREFIX", "/another-process")
			case "strip":
				t.Setenv("GCOV_PREFIX_STRIP", "1")
			case "stale":
				if err := os.MkdirAll(filepath.Join(root, "cpp", "old-build"), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			if err := start(t.Context(), root, func() error { return nil }); err == nil {
				t.Fatal("accepted invalid output")
			}
		})
	}
}

func TestStartDoesNotModifyAnOwnedDirectory(t *testing.T) {
	root := t.TempDir()
	for _, key := range []string{"GCOV_PREFIX", "GCOV_PREFIX_STRIP", "GCOV_ERROR_FILE"} {
		t.Setenv(key, "")
	}
	ready := filepath.Join(root, "ready")
	if err := os.WriteFile(ready, []byte("owner"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := start(t.Context(), root, func() error { return nil }); err == nil {
		t.Fatal("accepted occupied directory")
	}
	data, err := os.ReadFile(ready)
	if err != nil || string(data) != "owner" {
		t.Fatalf("owner marker changed: %q, %v", data, err)
	}
	if _, err := os.Stat(filepath.Join(root, "go")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("modified owned directory before claiming it: %v", err)
	}
	for _, key := range []string{"GCOV_PREFIX", "GCOV_PREFIX_STRIP", "GCOV_ERROR_FILE"} {
		if got := os.Getenv(key); got != "" {
			t.Fatalf("start mutated %s=%q on owned directory", key, got)
		}
	}
}

func TestServeProcessesOnlyValidRegularRequests(t *testing.T) {
	c := fixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan struct{})
	go func() { defer close(stopped); c.serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-stopped:
		case <-time.After(2 * time.Second):
			t.Error("collector did not stop after cancellation")
		}
	})
	id := strings.Repeat("e", 32)
	ignored := []string{"invalid-id", strings.Repeat("f", 32)}
	requests := filepath.Join(c.root, "requests")
	if err := os.WriteFile(filepath.Join(requests, ignored[0]), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(requests, ignored[0]), filepath.Join(requests, ignored[1])); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(requests, id), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, err := os.Stat(filepath.Join(c.root, "runs", id, "done.json"))
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("valid request was not processed")
		}
		time.Sleep(20 * time.Millisecond)
	}
	for _, name := range ignored {
		if _, err := os.Lstat(filepath.Join(requests, name)); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(filepath.Join(c.root, "runs", name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("processed invalid request %q: %v", name, err)
		}
	}
}

func TestRepeatedSnapshotsKeepPreviousData(t *testing.T) {
	c := fixture(t)
	first := requestSnapshot(t, c, strings.Repeat("1", 32))
	gcda := filepath.Join(c.root, "cpp", "probe.gcda")
	firstInfo, err := os.Stat(gcda)
	if err != nil {
		t.Fatal(err)
	}
	c.dump = func() error {
		if err := os.WriteFile(gcda, []byte("updated data"), 0o600); err != nil {
			t.Fatal(err)
		}
		// Simulate a coarse filesystem clock where two rewrites share the same mtime tick.
		if err := os.Chtimes(gcda, firstInfo.ModTime(), firstInfo.ModTime()); err != nil {
			t.Fatal(err)
		}
		return nil
	}
	second := requestSnapshot(t, c, strings.Repeat("2", 32))
	for run, want := range map[string]string{first: "native data", second: "updated data"} {
		got, err := os.ReadFile(filepath.Join(run, "cpp", "probe.gcda"))
		if err != nil || string(got) != want {
			t.Fatalf("snapshot changed: %q, %v", got, err)
		}
	}
}

func TestSnapshotDetectsRemovedAccumulatorBetweenSnapshots(t *testing.T) {
	c := fixture(t)
	requestSnapshot(t, c, strings.Repeat("1", 32))
	gcda := filepath.Join(c.root, "cpp", "probe.gcda")
	if err := os.Remove(gcda); err != nil {
		t.Fatal(err)
	}
	c.dump = func() error {
		t.Fatal("dump ran after a cumulative .gcda accumulator file was removed")
		return nil
	}
	second := requestSnapshot(t, c, strings.Repeat("2", 32))
	failure, err := os.ReadFile(filepath.Join(second, "error"))
	if err != nil || !strings.Contains(string(failure), "missing before dump") {
		t.Fatalf("failure marker: %q, %v; want missing before dump", failure, err)
	}
	if _, err := os.Stat(filepath.Join(second, "done.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("snapshot after accumulator loss published completion: %v", err)
	}
	// Failure must stay sticky on subsequent snapshots too.
	third := requestSnapshot(t, c, strings.Repeat("3", 32))
	if _, err := os.Stat(filepath.Join(third, "error")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(third, "done.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("subsequent snapshot published completion after accumulator loss: %v", err)
	}
}

func TestExecutableSHA256(t *testing.T) {
	sum, err := executableSHA256()
	if err != nil {
		t.Fatal(err)
	}
	if len(sum) != 64 || strings.ToLower(sum) != sum {
		t.Fatalf("unexpected sha256 format: %q", sum)
	}
	if _, err := hex.DecodeString(sum); err != nil {
		t.Fatalf("invalid hex sha256 %q: %v", sum, err)
	}
}
