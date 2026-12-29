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
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/cockroachdb/errors"
	"golang.org/x/sys/unix"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

// The request selects an exact release, never a URL, filename or digest.
// Keep these pins in sync with the native analyzer's archive verification.
type builtinArchive struct {
	filename string
	size     int64
	digest   string
	urls     []string
}

func lookupBuiltin(uri string) (builtinArchive, error) {
	cfg := &paramtable.Get().FunctionCfg
	var a builtinArchive
	var official string
	switch uri {
	case "builtin://sudachi/20261015":
		a = builtinArchive{
			filename: "sudachidict_core-20261015-py3-none-any.whl",
			size:     76_937_301,
			digest:   "6d7774b518e64c88a0578975d569590b3dae3b3c834f166486aa611879ee9d98",
			urls:     cfg.SudachiDownloadURLs.GetAsStrings(),
		}
		official = "https://files.pythonhosted.org/packages/3d/6a/9dddc36e33ff7f86e394315a77b90d0f41bfd161e011d77a8397662d53e0/" + a.filename
	case "builtin://kiwi/0.26.0":
		a = builtinArchive{
			filename: "kiwi_model_v0.26.0_base.tgz",
			size:     98_444_456,
			digest:   "544210d3570ab29d7de1bc9b0f386a7bc1858c795a7ae0db7b0000671aabe198",
			urls:     cfg.KiwiDownloadURLs.GetAsStrings(),
		}
		official = "https://github.com/bab2min/Kiwi/releases/download/v0.26.0/" + a.filename
	case "builtin://lindera/ipadic/2.7.0-20070801":
		return linderaArchive("ipadic", "mecab-ipadic-2.7.0-20070801.tar.gz", 12_240_922,
			"099e46e80d55e7c0d6906783aff713748e1ae90f46c5ef96ec153bbf09bf5550"), nil
	case "builtin://lindera/ipadic-neologd/0.0.7-20200820":
		return linderaArchive("ipadic-neologd", "mecab-ipadic-neologd-0.0.7-20200820.tar.gz", 83_748_006,
			"d55c02c204932858b179050554276a33364a9deffe15380ce7ac53edeb6a8ea2"), nil
	case "builtin://lindera/unidic/2.1.2":
		return linderaArchive("unidic", "unidic-mecab-2.1.2.tar.gz", 140_515_741,
			"24ac75fe4e44d973b55e65847c35fa4aec2db7a41a07b49ca125146db9fc1189"), nil
	case "builtin://lindera/ko-dic/2.1.1-20180720":
		return linderaArchive("ko-dic", "mecab-ko-dic-2.1.1-20180720.tar.gz", 49_767_335,
			"702ced21c6167e9d9aebc674ab5ee54af58d4443975f2940d37d0567c020591a"), nil
	case "builtin://lindera/cc-cedict/0.1.0-20200409":
		return linderaArchive("cc-cedict", "CC-CEDICT-MeCab-0.1.0-20200409.tar.gz", 8_229_477,
			"ed3cf9e3ec8a80647f0ec783dc09dad43b8ccad2e994f5eab6ff13a41d0916c8"), nil
	default:
		return builtinArchive{}, merr.WrapErrParameterInvalidMsg("unknown built-in file resource")
	}
	if len(a.urls) == 0 {
		a.urls = []string{official}
	}
	return a, nil
}

func linderaArchive(kind, filename string, size int64, digest string) builtinArchive {
	mirrors := paramtable.Get().FunctionCfg.LinderaDownloadUrls.GetValue()
	raw, ok := mirrors[kind]
	if !ok {
		// Match the optional leading dot accepted by the tokenizer configuration.
		raw = mirrors["."+kind]
	}
	urls := paramtable.ParseAsStings(raw)
	if len(urls) == 0 {
		urls = []string{"https://lindera.dev/" + filename}
	}
	return builtinArchive{filename: filename, size: size, digest: digest, urls: urls}
}

// ResolveBuiltinSource computes the stable registration path without doing I/O.
func ResolveBuiltinSource(cm storage.ChunkManager, uri string) (string, error) {
	a, err := lookupBuiltin(uri)
	if err != nil {
		return "", err
	}
	return a.destination(RestrictSource(cm))
}

func (a builtinArchive) destination(source *restrictedSource) (string, error) {
	if _, local := source.cm.(*storage.LocalChunkManager); local && (!filepath.IsAbs(source.root) || filepath.Clean(source.root) != source.root) {
		return "", merr.WrapErrParameterInvalidMsg("built-in file resource directory must be absolute and clean")
	}
	return source.ResolvePath(source.root + "/builtin/" + a.filename)
}

type builtinKey struct {
	cm   storage.ChunkManager
	path string
}

var builtinFlights syncutil.FlightGroup[builtinKey, struct{}]

// PrepareBuiltinSource materializes a pinned archive before the registration
// broadcast. It may wait for storage or HTTPS and must run outside DDL locks.
func PrepareBuiltinSource(ctx context.Context, cm storage.ChunkManager, uri string, limit int64) error {
	a, err := lookupBuiltin(uri)
	if err != nil {
		return err
	}
	return a.prepare(ctx, RestrictSource(cm), limit, nil)
}

func (a builtinArchive) prepare(ctx context.Context, source *restrictedSource, limit int64, transport http.RoundTripper) error {
	if limit > 0 && a.size > limit {
		return merr.WrapErrParameterTooLarge("built-in archive", "exceeds common.fileResource.maxFileSize")
	}
	dst, err := a.destination(source)
	if err != nil {
		return err
	}
	_, err = builtinFlights.Do(ctx, builtinKey{source.cm, dst}, func(ctx context.Context) (struct{}, error) {
		ctx, cancel := context.WithTimeout(ctx, paramtable.Get().CommonCfg.FileResourceDownloadTimeout.GetAsDurationByParse())
		defer cancel()
		return struct{}{}, a.install(ctx, source, dst, transport)
	})
	return err
}

func (a builtinArchive) install(ctx context.Context, source *restrictedSource, dst string, transport http.RoundTripper) error {
	_, local := source.cm.(*storage.LocalChunkManager)
	var dir int
	if local {
		var err error
		dir, err = openBuiltinDir(source.root)
		if err != nil {
			return err
		}
		defer unix.Close(dir)
	}
	// An operator can pre-stage the archive for disconnected installations.
	if ok, err := a.checkStored(ctx, source, dst); err != nil || ok {
		return err
	}
	data, err := a.download(ctx, transport)
	if err != nil {
		return err
	}
	if local {
		if err := publishBuiltin(ctx, dir, a.filename, data); err != nil && !errors.Is(err, unix.EEXIST) {
			return err
		}
	} else {
		// ChunkManager has no conditional PUT. Recheck after the network wait
		// to verify files staged in the meantime before publishing.
		if ok, err := a.checkStored(ctx, source, dst); err != nil || ok {
			return err
		}
		if err := source.cm.Write(ctx, dst, data); err != nil {
			return err
		}
	}
	ok, err := a.checkStored(ctx, source, dst)
	if err != nil {
		return err
	}
	if !ok {
		return merr.WrapErrIoFailedMsg("built-in archive missing after publication")
	}
	return nil
}

func (a builtinArchive) checkStored(ctx context.Context, source *restrictedSource, dst string) (bool, error) {
	size, err := source.Size(ctx, dst)
	if errors.Is(err, merr.ErrIoKeyNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if size != a.size {
		return false, merr.WrapErrIoFailedMsg("stored built-in archive has unexpected size")
	}
	r, err := source.Reader(ctx, dst)
	if err != nil {
		return false, err
	}
	defer r.Close()
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(r, a.size+1))
	if err != nil {
		return false, err
	}
	if n != a.size || hex.EncodeToString(h.Sum(nil)) != a.digest {
		return false, merr.WrapErrIoFailedMsg("stored built-in archive checksum mismatch")
	}
	return true, ctx.Err()
}

// Only the official Kiwi release endpoint needs a cross-origin redirect.
func builtinRedirect(req *http.Request, via []*http.Request) error {
	origin, target := via[0].URL.Host, req.URL.Host
	githubAsset := origin == "github.com" && target == "release-assets.githubusercontent.com"
	if len(via) >= 5 || req.URL.Scheme != "https" || req.URL.User != nil || (target != origin && !githubAsset) {
		return http.ErrUseLastResponse
	}
	req.Header.Del("Referer")
	return nil
}

func (a builtinArchive) download(ctx context.Context, transport http.RoundTripper) ([]byte, error) {
	client := &http.Client{Transport: transport, CheckRedirect: builtinRedirect, Timeout: 180 * time.Second}
	// ChunkManager.Write takes a byte slice. Reuse a fixed-size buffer across
	// mirrors, including a sentinel byte to detect overlong chunked responses.
	var buf []byte
	reason := "no valid HTTPS mirror"
	for _, url := range a.urls {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil || req.URL.Scheme != "https" || req.URL.Host == "" || req.URL.User != nil {
			continue
		}
		req.Header.Set("Accept-Encoding", "identity")
		resp, err := client.Do(req)
		if err != nil {
			reason = "request failed"
			continue
		}
		if resp.StatusCode != http.StatusOK || (resp.ContentLength >= 0 && resp.ContentLength != a.size) {
			reason = "unexpected HTTP status or content length"
			resp.Body.Close()
			continue
		}
		if buf == nil {
			buf = make([]byte, a.size+1)
		}
		_, err = io.ReadFull(resp.Body, buf[:a.size])
		if err == nil {
			// Accept only a clean EOF immediately after the last expected byte.
			_, err = io.ReadFull(resp.Body, buf[a.size:])
		} else {
			resp.Body.Close()
			reason = "incomplete response"
			continue
		}
		resp.Body.Close()
		if !errors.Is(err, io.EOF) {
			reason = "unexpected end of archive"
			continue
		}
		sum := sha256.Sum256(buf[:a.size])
		if hex.EncodeToString(sum[:]) == a.digest {
			return buf[:a.size], ctx.Err()
		}
		reason = "checksum mismatch"
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// A configured mirror or its redirect can contain a signed query string.
	return nil, merr.WrapErrIoFailedMsg("failed to download and verify built-in archive %s: %s", a.filename, reason)
}

// Pin the destination directory across the HTTPS request. New local deployments
// need not have created the configured admission directory yet.
func openBuiltinDir(root string) (int, error) {
	if err := os.MkdirAll(root, 0o750); err != nil {
		return -1, merr.WrapErrIoFailedMsg("cannot create file resource directory")
	}
	const flags = unix.O_DIRECTORY | unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NOFOLLOW
	fd, err := unix.Open(root, flags, 0)
	if err != nil {
		return -1, err
	}
	defer unix.Close(fd)
	if dir, err := unix.Openat(fd, "builtin", flags, 0); !errors.Is(err, unix.ENOENT) {
		return dir, err
	}
	if err := unix.Mkdirat(fd, "builtin", 0o750); err != nil && !errors.Is(err, unix.EEXIST) {
		return -1, err
	}
	return unix.Openat(fd, "builtin", flags, 0)
}

// Link a fully written file into place without replacing an existing entry.
func publishBuiltin(ctx context.Context, dir int, name string, data []byte) error {
	temp := ".milvus-tmp-" + rand.Text()
	fd, err := unix.Openat(dir, temp, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_CLOEXEC, 0o640)
	if err != nil {
		return err
	}
	defer unix.Unlinkat(dir, temp, 0)
	f := os.NewFile(uintptr(fd), temp)
	defer f.Close()
	if _, err := f.Write(data); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return unix.Linkat(dir, temp, dir, name, 0)
}
