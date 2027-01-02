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

package fileresource

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/analyzer/canalyzer"
	"github.com/milvus-io/milvus/internal/util/analyzer/dictconfig"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestBuiltinSourceSelectors(t *testing.T) {
	setSourceRoot(t, "")
	cm := mocks.NewChunkManager(t)
	cm.EXPECT().RootPath().Return("objects")
	for selector, file := range map[string]string{
		"sudachi:20261015":                      "sudachidict_core-20261015-py3-none-any.whl",
		"kiwi:0.26.0":                           "kiwi_model_v0.26.0_base.tgz",
		"lindera:ipadic:2.7.0-20070801":         "mecab-ipadic-2.7.0-20070801.tar.gz",
		"lindera:ipadic-neologd:0.0.7-20200820": "mecab-ipadic-neologd-0.0.7-20200820.tar.gz",
		"lindera:unidic:2.1.2":                  "unidic-mecab-2.1.2.tar.gz",
		"lindera:ko-dic:2.1.1-20180720":         "mecab-ko-dic-2.1.1-20180720.tar.gz",
		"lindera:cc-cedict:0.1.0-20200409":      "CC-CEDICT-MeCab-0.1.0-20200409.tar.gz",
	} {
		require.True(t, IsBuiltinSource(selector))
		source, err := NewBuiltinSource(cm, selector)
		require.NoError(t, err)
		require.Equal(t, "objects/file_resource/builtin/"+file, source.Path())
		require.NotEmpty(t, source.archive.URLs, selector)
		for _, url := range source.archive.URLs {
			require.True(t, strings.HasPrefix(url, "https://") && strings.HasSuffix(url, "/"+file), selector)
		}
		require.ErrorIs(t, source.Prepare(t.Context(), 1), merr.ErrParameterTooLarge)
	}
	for _, selector := range []string{
		"https://example.com/file", "sudachi:latest", "sudachi:20261015/..",
		"kiwi:latest", "kiwi:0.26.0?url=x", "lindera:ipadic:latest",
		"lindera:ko_dic:2.1.1-20180720", "lindera:cc-cedict:0.1.0-20200409?url=x",
		"lindera:unidic:2.1.2/..", "lindera:ipadic:2/3",
	} {
		_, err := NewBuiltinSource(cm, selector)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	}
	cfg := paramtable.Get()
	setting := &cfg.FunctionCfg.KiwiDownloadURLs
	t.Cleanup(func() { cfg.Reset(setting.Key) })
	require.NoError(t, cfg.Save(setting.Key, "https://first.invalid/a, https://second.invalid/b"))
	a, err := lookupBuiltin("kiwi:0.26.0")
	require.NoError(t, err)
	require.Equal(t, []string{"https://first.invalid/a", "https://second.invalid/b"}, a.URLs)

	require.NoError(t, cfg.Save(setting.Key, ""))
	a, err = lookupBuiltin("kiwi:0.26.0")
	require.NoError(t, err)
	require.Equal(t, []string{setting.DefaultValue}, a.URLs)
}

func TestConfiguredDictionaryRegistration(t *testing.T) {
	root := t.TempDir()
	setSourceRoot(t, root)
	cm := storage.NewLocalChunkManager()
	cfg := paramtable.Get()
	key := cfg.FunctionCfg.DictionaryVersions.Key
	defer cfg.Reset(key)
	setVersion := func(filename, digest string, urls ...string) {
		t.Helper()
		entry := map[string]any{"kind": "kiwi", "version": "0.27.1", "filename": filename, "size": 4, "sha256": digest}
		if len(urls) > 0 {
			entry["urls"] = urls
		}
		data, err := json.Marshal([]map[string]any{entry})
		require.NoError(t, err)
		require.NoError(t, cfg.Save(key, string(data)))
	}
	setVersion("model-0.27.1.tgz", testArchive().SHA256)
	const selector = "kiwi:0.27.1"
	pinned, err := NewBuiltinSource(cm, selector)
	require.NoError(t, err)
	path := pinned.Path()
	require.Equal(t, filepath.Join(root, "builtin", "model-0.27.1.tgz"), path)
	require.False(t, IsBuiltinSource(path))
	require.False(t, IsBuiltinSource("dictionaries/local.whl"))
	require.Empty(t, pinned.archive.URLs)
	require.ErrorContains(t, pinned.Prepare(t.Context(), 4), "pre-stage")
	require.NoError(t, os.WriteFile(path, []byte("data"), 0o600))
	require.NoError(t, pinned.Prepare(t.Context(), 4))
	require.ErrorIs(t, pinned.Prepare(t.Context(), 3), merr.ErrParameterTooLarge)

	// Configuration can change while the DDL lock is released. The original
	// registration must still verify the file it resolved before unlocking.
	setVersion("other.tgz", strings.Repeat("ab", 32))
	current, err := NewBuiltinSource(cm, selector)
	require.NoError(t, err)
	require.NotEqual(t, path, current.Path())
	require.Equal(t, path, pinned.Path())
	require.NoError(t, pinned.Prepare(t.Context(), 4))
	require.NoFileExists(t, current.Path())

	require.NoError(t, os.Remove(path))
	setVersion("model-0.27.1.tgz", testArchive().SHA256, "http://mirror.test/model.tgz")
	source, err := NewBuiltinSource(cm, selector)
	require.NoError(t, err)
	_, err = source.archive.download(t.Context(), builtinTransport(func(req *http.Request) (*http.Response, error) {
		require.Equal(t, "http://mirror.test/model.tgz", req.URL.String())
		return &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": []string{"http://mirror.test/redirected"}}, Body: http.NoBody}, nil
	}))
	require.ErrorContains(t, err, "unexpected HTTP status")
	err = source.prepare(t.Context(), 4, builtinTransport(func(*http.Request) (*http.Response, error) {
		return builtinResponse("fake"), nil
	}))
	require.ErrorContains(t, err, "checksum mismatch")
	require.NoFileExists(t, path)
	var calls atomic.Int32
	transport := builtinTransport(func(req *http.Request) (*http.Response, error) {
		calls.Add(1)
		if req.URL.String() != "http://mirror.test/model.tgz" {
			return nil, fmt.Errorf("unexpected mirror")
		}
		return builtinResponse("data"), nil
	})
	downloadKey := cfg.FunctionCfg.EnableDictionaryDownload.Key
	defer cfg.Reset(downloadKey)
	require.NoError(t, cfg.Save(downloadKey, "false"))
	require.ErrorContains(t, source.prepare(t.Context(), 4, transport), "disabled")
	require.NoFileExists(t, path)
	require.NoError(t, os.WriteFile(path, []byte("data"), 0o600))
	require.NoError(t, source.prepare(t.Context(), 4, transport))
	require.Zero(t, calls.Load())

	require.NoError(t, os.Remove(path))
	require.NoError(t, cfg.Save(downloadKey, "true"))
	require.NoError(t, source.prepare(t.Context(), 4, transport))
	require.EqualValues(t, 1, calls.Load())
	require.FileExists(t, path)
}

func TestBuiltinLinderaMirrorsWithoutYAMLKey(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("MILVUSCONF", dir)
	t.Setenv("MILVUS_CONF_FUNCTION_ANALYZER_LINDERA_DOWNLOAD_URLS_IPADIC", "https://mirror.test/ipadic")
	require.NoError(t, os.WriteFile(filepath.Join(dir, "milvus.yaml"), []byte("function:\n  analyzer:\n    on_error: panic\n"), 0o600))
	base := paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.Files([]string{"milvus.yaml"}))
	t.Cleanup(base.Manager().Close)
	cfg := paramtable.NewComponentParamForConfigGeneration(base)
	defer mockey.Mock(paramtable.Get).Return(cfg).Build().UnPatch()

	check := func(want []string) {
		t.Helper()
		a, err := lookupBuiltin("lindera:ipadic:2.7.0-20070801")
		require.NoError(t, err)
		opts, err := canalyzer.BuildRuntimeOptions()
		require.NoError(t, err)
		require.Equal(t, want, opts[canalyzer.LinderaDictURLKey].(map[string][]string)["ipadic"])
		if len(want) == 0 {
			want = []string{"https://lindera.dev/" + a.Filename}
		}
		require.Equal(t, want, a.URLs)
	}
	check([]string{"https://mirror.test/ipadic"})
	key := cfg.FunctionCfg.LinderaDownloadUrls.KeyPrefix + "ipadic"
	require.NoError(t, cfg.SaveGroup(map[string]string{key: "https://override.test/ipadic"}))
	check([]string{"https://override.test/ipadic"})
	require.NoError(t, cfg.SaveGroup(map[string]string{key: ""}))
	check([]string{})
}

func TestBuiltinLinderaMirrors(t *testing.T) {
	paramtable.Init()
	cfg := paramtable.Get()
	const selector = "lindera:ipadic-neologd:0.0.7-20200820"
	const key = "function.analyzer.lindera.download_urls.ipadic-neologd"
	t.Cleanup(func() { cfg.Reset(key) })
	require.NoError(t, cfg.SaveGroup(map[string]string{key: "https://first.invalid/a, https://second.invalid/b"}))
	a, err := lookupBuiltin(selector)
	require.NoError(t, err)
	require.Equal(t, []string{"https://first.invalid/a", "https://second.invalid/b"}, a.URLs)

	// A non-empty list replaces the official source even if all URLs are rejected.
	require.NoError(t, cfg.SaveGroup(map[string]string{key: "http://rejected.invalid/dict"}))
	a, err = lookupBuiltin(selector)
	require.NoError(t, err)
	_, err = a.download(t.Context(), builtinTransport(func(*http.Request) (*http.Response, error) {
		t.Fatal("insecure mirrors must not trigger a request or a public fallback")
		return nil, nil
	}))
	require.ErrorContains(t, err, "no valid HTTPS mirror")

	require.NoError(t, cfg.SaveGroup(map[string]string{key: ""}))
	a, err = lookupBuiltin(selector)
	require.NoError(t, err)
	require.Equal(t, []string{"https://lindera.dev/" + a.Filename}, a.URLs)
}

type builtinTransport func(*http.Request) (*http.Response, error)

func (f builtinTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func builtinResponse(data string) *http.Response {
	return &http.Response{StatusCode: http.StatusOK, ContentLength: -1, Body: io.NopCloser(strings.NewReader(data))}
}

func testArchive() builtinArchive {
	return builtinArchive{Archive: dictconfig.Archive{
		Filename: "model.tgz",
		Metadata: dictconfig.Metadata{Size: 4, SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("data")))},
		URLs:     []string{"https://mirror.invalid/file"},
	}}
}

func TestBuiltinSourceLocal(t *testing.T) {
	setSourceRoot(t, "")
	root := t.TempDir()
	setting := &paramtable.Get().LocalStorageCfg.Path
	old := setting.SwapTempValue(root)
	t.Cleanup(func() { setting.SwapTempValue(old) })
	a := testArchive()
	src, err := a.bind(storage.NewLocalChunkManager())
	require.NoError(t, err)
	dst := filepath.Join(root, "file_resource", "builtin", a.Filename)
	var calls atomic.Int32
	rt := builtinTransport(func(*http.Request) (*http.Response, error) {
		calls.Add(1)
		return builtinResponse("data"), nil
	})
	var group errgroup.Group
	for range 12 {
		group.Go(func() error { return src.prepare(t.Context(), 4, rt) })
	}
	require.NoError(t, group.Wait())
	content, err := os.ReadFile(dst)
	require.NoError(t, err)
	require.Equal(t, "data", string(content))
	reopened, err := a.bind(storage.NewLocalChunkManager())
	require.NoError(t, err)
	require.NoError(t, reopened.prepare(t.Context(), 0, rt))
	require.EqualValues(t, 1, calls.Load())

	// A wrong digest in an existing file must never trigger automatic repair.
	require.NoError(t, os.WriteFile(dst, []byte("oops"), 0o600))
	require.ErrorContains(t, src.prepare(t.Context(), 4, rt), "checksum mismatch")
	content, err = os.ReadFile(dst)
	require.NoError(t, err)
	require.Equal(t, "oops", string(content))
	require.EqualValues(t, 1, calls.Load())
}

func TestBuiltinSourceAcquireAfterRestart(t *testing.T) {
	setSourceRoot(t, t.TempDir())
	cm := storage.NewLocalChunkManager()
	sudachi, err := lookupBuiltin("sudachi:20261015")
	require.NoError(t, err)
	a := testArchive()
	a.Filename = sudachi.Filename
	source, err := a.bind(cm)
	require.NoError(t, err)
	dst := source.Path()
	var requests atomic.Int32
	require.NoError(t, source.prepare(t.Context(), a.Size, builtinTransport(func(*http.Request) (*http.Response, error) {
		requests.Add(1)
		return builtinResponse("data"), nil
	})))

	const params = `{"tokenizer":{"type":"sudachi","system_resource":{"type":"remote","resource_name":"ja_core"}}}`
	// Validation discovers the name. A fresh worker uses the stored ID and its own empty cache.
	for _, ids := range [][]int64{nil, {7}} {
		manager := NewAnalyzerResourceManager(storage.NewLocalChunkManager(), func(_ context.Context, gotIDs []int64, names []string) ([]*internalpb.FileResourceInfo, error) {
			require.Equal(t, ids, gotIDs)
			if ids == nil {
				require.Equal(t, []string{"ja_core"}, names)
			} else {
				require.Empty(t, names)
			}
			return []*internalpb.FileResourceInfo{{Id: 7, Name: "ja_core", Path: dst}}, nil
		})
		manager.localPath = t.TempDir()
		resources, err := manager.Acquire(t.Context(), ids, params)
		require.NoError(t, err)
		require.JSONEq(t, `{"storage_name":"analyzer-demand","resource_map":{"ja_core":7}}`, resources.ExtraInfo())
		require.JSONEq(t, `{"storage_name":"analyzer-demand","resource_map":{"ja_core":7},"resource_file_names":{"ja_core":"sudachidict_core-20261015-py3-none-any.whl"},"validate_resource_names":true}`, resources.validationExtra)
		local := filepath.Join(manager.resourcePath(7), a.Filename)
		content, err := os.ReadFile(local)
		require.NoError(t, err)
		require.Equal(t, "data", string(content))
		resources.Close()
		manager.Close()
		require.NoFileExists(t, local)
	}
	require.EqualValues(t, 1, requests.Load())
}

func TestBuiltinSourceLocalNoReplace(t *testing.T) {
	root := t.TempDir()
	setSourceRoot(t, root)
	a := testArchive()
	src, err := a.bind(storage.NewLocalChunkManager())
	require.NoError(t, err)
	dir := filepath.Join(root, "builtin")
	dst := filepath.Join(dir, a.Filename)
	rt := builtinTransport(func(*http.Request) (*http.Response, error) {
		if err := os.WriteFile(dst, []byte("kept"), 0o600); err != nil {
			return nil, err
		}
		return builtinResponse("data"), nil
	})
	require.ErrorContains(t, src.prepare(t.Context(), 4, rt), "checksum mismatch")
	content, err := os.ReadFile(dst)
	require.NoError(t, err)
	require.Equal(t, "kept", string(content))

	// Neither the destination nor its parent can redirect a download.
	target := t.TempDir()
	require.NoError(t, os.Remove(dst))
	require.NoError(t, os.Symlink(filepath.Join(target, a.Filename), dst))
	require.Error(t, src.prepare(t.Context(), 4, rt))
	require.NoError(t, os.Remove(dst))
	require.NoError(t, os.Remove(dir))
	require.NoError(t, os.Symlink(target, dir))
	require.Error(t, src.prepare(t.Context(), 4, rt))
	require.NoFileExists(t, filepath.Join(target, a.Filename))
}

func TestBuiltinSourceRemote(t *testing.T) {
	setSourceRoot(t, "resources")
	cm := mocks.NewChunkManager(t)
	src, err := testArchive().bind(cm)
	require.NoError(t, err)
	dst := "resources/builtin/model.tgz"
	require.Equal(t, dst, src.Path())
	// A refresh after DDL admission must not redirect the download or its verification.
	setSourceRoot(t, "replacement")
	cm.EXPECT().Size(mock.Anything, dst).Return(0, merr.WrapErrIoKeyNotFound(dst)).Twice()
	cm.EXPECT().Write(mock.Anything, dst, []byte("data")).Return(nil).Once()
	rt := builtinTransport(func(*http.Request) (*http.Response, error) {
		return builtinResponse("data"), nil
	})
	require.NoError(t, src.prepare(t.Context(), 4, rt))
	// Only a subsequent registration needs to read the stored archive.
	cm.EXPECT().Size(mock.Anything, dst).Return(4, nil).Once()
	cm.EXPECT().Reader(mock.Anything, dst).Return(newMockReader("oops"), nil).Once()
	require.ErrorContains(t, src.Prepare(t.Context(), 4), "checksum mismatch")
}

func TestBuiltinMirrorVerification(t *testing.T) {
	a := testArchive()
	a.URLs = []string{
		"http://rejected.invalid",
		"https://mirror.invalid/redir?signature=secret",
		"https://mirror.invalid/unavailable",
		"https://mirror.invalid/broken?token=secret",
		"https://mirror.invalid/short",
		"https://mirror.invalid/long",
		"https://mirror.invalid/corrupt",
	}
	rt := builtinTransport(func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case "/redir":
			return &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": []string{"https://other.invalid/danger"}}, Body: http.NoBody}, nil
		case "/unavailable":
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: http.NoBody}, nil
		case "/broken":
			return nil, io.ErrClosedPipe
		case "/short":
			return builtinResponse("dat"), nil
		case "/long":
			return builtinResponse("datax"), nil
		case "/corrupt":
			return builtinResponse("oops"), nil
		case "/valid":
			return builtinResponse("data"), nil
		default:
			t.Errorf("unexpected destination: %s", r.URL.Host)
			return nil, io.EOF
		}
	})
	_, err := a.download(t.Context(), rt)
	require.Error(t, err)
	require.NotContains(t, err.Error(), "secret")
	a.URLs = append(a.URLs, "https://mirror.invalid/valid")
	data, err := a.download(t.Context(), rt)
	require.NoError(t, err)
	require.Equal(t, "data", string(data))

	// A canceled request must not proceed to the next mirror.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = a.download(ctx, rt)
	require.ErrorIs(t, err, context.Canceled)
}

func TestBuiltinReleaseRedirect(t *testing.T) {
	a := testArchive()
	a.URLs = []string{"https://github.com/owner/project/releases/download/version/file"}
	rt := builtinTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "github.com" {
			return &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": []string{"https://release-assets.githubusercontent.com/archive"}}, Body: http.NoBody}, nil
		}
		require.Equal(t, "release-assets.githubusercontent.com", r.URL.Host)
		require.Empty(t, r.Referer())
		return builtinResponse("data"), nil
	})
	data, err := a.download(t.Context(), rt)
	require.NoError(t, err)
	require.Equal(t, "data", string(data))
}

func TestBuiltinMirrorRetryability(t *testing.T) {
	setSourceRoot(t, t.TempDir())
	a := testArchive()
	a.URLs = []string{"https://first.invalid/file?token=secret", "https://second.invalid/file?token=secret"}
	src, err := a.bind(storage.NewLocalChunkManager())
	require.NoError(t, err)
	for _, tc := range []struct {
		name      string
		first     int
		second    int
		retriable bool
	}{
		{"unavailable", http.StatusServiceUnavailable, http.StatusServiceUnavailable, true},
		{"unavailable then missing", http.StatusServiceUnavailable, http.StatusNotFound, true},
		{"missing", http.StatusNotFound, http.StatusNotFound, false},
		{"checksum mismatch", http.StatusOK, http.StatusOK, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mirrors []string
			err := src.prepare(t.Context(), a.Size, builtinTransport(func(r *http.Request) (*http.Response, error) {
				mirrors = append(mirrors, r.URL.Host)
				resp := builtinResponse("oops") // Correct size, wrong digest.
				resp.StatusCode = tc.first
				if r.URL.Host == "second.invalid" {
					resp.StatusCode = tc.second
				}
				return resp, nil
			}))
			require.Error(t, err)
			require.Equal(t, []string{"first.invalid", "second.invalid"}, mirrors)
			status := merr.Status(err)
			require.NotContains(t, status.String(), "secret")
			require.Equal(t, tc.retriable, status.GetRetriable())
			forwarded := merr.Status(merr.Error(status))
			require.Equal(t, status.GetCode(), forwarded.GetCode())
			require.Equal(t, tc.retriable, forwarded.GetRetriable())
		})
	}
}

func TestBuiltinDownloadTimeout(t *testing.T) {
	setSourceRoot(t, t.TempDir())
	timeout := &paramtable.Get().CommonCfg.FileResourceDownloadTimeout
	old := timeout.SwapTempValue("20ms")
	t.Cleanup(func() { timeout.SwapTempValue(old) })
	a := testArchive()
	rt := builtinTransport(func(r *http.Request) (*http.Response, error) {
		<-r.Context().Done()
		return nil, r.Context().Err()
	})
	src, err := a.bind(storage.NewLocalChunkManager())
	require.NoError(t, err)
	require.ErrorIs(t, src.prepare(t.Context(), 4, rt), context.DeadlineExceeded)
	require.NoFileExists(t, src.Path())

	// The HTTP client must not shorten a longer configured download budget.
	timeout.SwapTempValue("5m")
	var deadline time.Time
	earliest := time.Now().Add(5 * time.Minute)
	require.NoError(t, src.prepare(t.Context(), a.Size, builtinTransport(func(r *http.Request) (*http.Response, error) {
		deadline, _ = r.Context().Deadline()
		return builtinResponse("data"), nil
	})))
	require.WithinRange(t, deadline, earliest, time.Now().Add(5*time.Minute))
}
