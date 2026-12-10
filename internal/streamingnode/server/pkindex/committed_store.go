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

package pkindex

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"sync"

	"github.com/cockroachdb/errors"

	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
)

// committedStore owns the local committed/ SST directory of one vchannel,
// resolves missing tables from object storage, and serializes committed table
// set installations against the vchannel engine.
type committedStore struct {
	dir         string
	sstBasePath string
	remote      pkroot.Store
	logger      *mlog.Logger

	mu               sync.Mutex
	installedVersion int64
	installedPaths   map[sst.ID]string
}

func newCommittedStore(dir, sstBasePath string, remote pkroot.Store, logger *mlog.Logger) *committedStore {
	return &committedStore{
		dir:         dir,
		sstBasePath: sstBasePath,
		remote:      remote,
		logger:      logger,
	}
}

// committedPath returns the local file of committed table id under dir.
func committedPath(dir string, id sst.ID) string {
	return filepath.Join(dir, strconv.FormatInt(int64(id), 10)+sst.Extension)
}

// linkCommitted hard-links a staged table into dir and returns the path of
// the link. The staged file goes away when its generation retires, and the
// link keeps the table on local disk. It reuses a link from an earlier attempt.
func linkCommitted(dir string, s engine.StagedTable) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", pkroot.MarkIO(err, "create committed dir %s", dir)
	}
	path := committedPath(dir, s.Info.ID)
	if err := os.Link(s.Path, path); err != nil && !errors.Is(err, fs.ErrExist) {
		return "", pkroot.MarkIO(err, "link sst %d to %s", s.Info.ID, path)
	}
	return path, nil
}

// linkStaged hard-links s into the local committed directory.
func (s *committedStore) linkStaged(t engine.StagedTable) (string, error) {
	return linkCommitted(s.dir, t)
}

// linkAlias hard-links an existing local committed file src under a new table ID.
func (s *committedStore) linkAlias(src string, id sst.ID) (string, error) {
	path := committedPath(s.dir, id)
	if err := os.Link(src, path); err != nil && !errors.Is(err, fs.ErrExist) {
		return "", pkroot.MarkIO(err, "link sst %d to %s", int64(id), path)
	}
	return path, nil
}

// removeLinks removes obsolete local committed hard-links after a table rename.
func (s *committedStore) removeLinks(ctx context.Context, paths map[sst.ID]string) {
	for id, path := range paths {
		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			s.logger.Warn(ctx, "failed to remove the local link of a renamed table",
				mlog.Int64("sstID", int64(id)), mlog.String("path", path), mlog.Err(err))
		}
	}
}

// version returns the version of the installed manifest, 0 when none is installed.
func (s *committedStore) version() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.installedVersion
}

// installIfNewer installs the tables of m into eng when m is newer than the
// installed manifest, and retires gens in the same step. local maps the tables
// of this handover to their local files.
//
// It finds the local file of every table of m in this order: local, the
// tables that the store installed before, the committed directory (the links
// survive a restart), and last a download from remote. It downloads outside mu
// and checks the version again under it.
func (s *committedStore) installIfNewer(ctx context.Context, eng *engine.Engine, m ManifestView, local map[sst.ID]string, gens ...engine.Generation) error {
	s.mu.Lock()
	newer := m.Version > s.installedVersion
	known := make(map[sst.ID]string, len(m.Tables))
	for _, ref := range m.Tables {
		if p, ok := s.installedPaths[ref.ID]; ok {
			known[ref.ID] = p
		}
	}
	s.mu.Unlock()

	if !newer {
		return s.retireCovered(ctx, eng, m, gens)
	}

	tables := make([]engine.CommittedTable, 0, len(m.Tables))
	for _, ref := range m.Tables {
		path, err := s.resolveLocal(ctx, m.SSTBasePath, ref.ID, local, known)
		if err != nil {
			return err
		}
		tables = append(tables, engine.CommittedTable{Info: ref, Path: path})
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if m.Version <= s.installedVersion {
		return s.retireCoveredLocked(ctx, eng, m, gens)
	}
	if err := eng.InstallCommitted(ctx, tables, gens...); err != nil {
		return err
	}
	// TODO: no code deletes a local committed file. A compaction must delete
	// the files of the tables that leave the set.
	paths := make(map[sst.ID]string, len(tables))
	for _, t := range tables {
		paths[t.Info.ID] = t.Path
	}
	s.installedVersion = m.Version
	s.installedPaths = paths
	return nil
}

// retireCovered drops gens when a newer manifest than m is installed.
func (s *committedStore) retireCovered(ctx context.Context, eng *engine.Engine, m ManifestView, gens []engine.Generation) error {
	if len(gens) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.retireCoveredLocked(ctx, eng, m, gens)
}

// retireCoveredLocked drops gens when the installed manifest is not older than
// m. m covers gens, and a later version keeps covering what m covers, so the
// installed tables hold the data of gens. Without the drop, gens stay frozen,
// and the next handover sends their committed tables again. The caller holds mu.
func (s *committedStore) retireCoveredLocked(ctx context.Context, eng *engine.Engine, m ManifestView, gens []engine.Generation) error {
	if len(gens) == 0 {
		return nil
	}
	// One call: the engine retires only the oldest frozen generations as a
	// whole, a younger one left behind would mask the installed tables.
	if err := eng.DropFrozen(ctx, gens...); err != nil {
		s.logger.Warn(ctx, "failed to drop the frozen generations that a newer manifest covers",
			mlog.Int("generations", len(gens)), mlog.Int64("manifestVersion", m.Version), mlog.Err(err))
	}
	return nil
}

// resolveLocal returns the local file of table id, downloading it from remote
// when no local copy exists.
func (s *committedStore) resolveLocal(ctx context.Context, basePath string, id sst.ID, local, known map[sst.ID]string) (string, error) {
	if p, ok := local[id]; ok {
		return p, nil
	}
	if p, ok := known[id]; ok {
		return p, nil
	}
	path := committedPath(s.dir, id)
	if _, err := os.Stat(path); err == nil {
		return path, nil
	} else if !os.IsNotExist(err) {
		return "", pkroot.MarkIO(err, "stat committed sst %s", path)
	}
	if err := os.MkdirAll(s.dir, 0o755); err != nil {
		return "", pkroot.MarkIO(err, "create committed dir %s", s.dir)
	}
	if err := s.remote.DownloadFile(ctx, pkroot.SSTKey(basePath, int64(id)), path); err != nil {
		return "", err
	}
	s.logger.Info(ctx, "downloaded a committed primary key index table", mlog.Int64("sstID", int64(id)))
	return path, nil
}

// wipeLeftoverDirs removes all of dirs when any of them exists and is non-empty,
// returning whether any leftover files were wiped.
func wipeLeftoverDirs(dirs ...string) (bool, error) {
	leftover, err := hasLeftover(dirs...)
	if err != nil || !leftover {
		return false, err
	}
	for _, d := range dirs {
		if err := os.RemoveAll(d); err != nil {
			return false, pkroot.MarkIO(err, "remove dir %s", d)
		}
	}
	return true, nil
}

// hasLeftover reports whether any of dirs exists and is not empty.
func hasLeftover(dirs ...string) (bool, error) {
	for _, d := range dirs {
		ents, err := os.ReadDir(d)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return false, pkroot.MarkIO(err, "list dir %s", d)
		}
		if len(ents) > 0 {
			return true, nil
		}
	}
	return false, nil
}
