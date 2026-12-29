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
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"

	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// errResetDuringCommit signals that a TruncateCollection Reset ran after the
// handover prepared its snapshot, so the commit must be discarded cleanly.
var errResetDuringCommit = errors.New("primary key index was reset during handover")

// sstStore owns the local sst/ directory of one vchannel (holding staged and
// committed SST hard-links and downloaded tables), resolves missing tables
// from object storage, and serializes committed table set installations
// against the vchannel engine.
type sstStore struct {
	dir         string
	sstBasePath string
	remote      pkroot.Store
	logger      *mlog.Logger

	mu                sync.Mutex
	installedVersion  int64
	installedPaths    map[sst.ID]string
	retainedDownloads map[sst.ID]string
	resetEpoch        uint64
}

func newSSTStore(dir, sstBasePath string, remote pkroot.Store, logger *mlog.Logger) *sstStore {
	return &sstStore{
		dir:         dir,
		sstBasePath: sstBasePath,
		remote:      remote,
		logger:      logger,
	}
}

// sstPath returns the local SST file of table id under dir.
func sstPath(dir string, id sst.ID) string {
	return filepath.Join(dir, strconv.FormatInt(int64(id), 10)+sst.Extension)
}

// linkSST hard-links a staged table into dir and returns the path of the link.
// The staged file goes away when its generation retires, and the link keeps the
// table on local disk. It reuses a link from an earlier attempt.
func linkSST(dir string, s engine.StagedTable) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", pkroot.MarkIO(err, "create sst dir %s", dir)
	}
	path := sstPath(dir, s.Info.ID)
	if err := os.Link(s.Path, path); err != nil && !errors.Is(err, fs.ErrExist) {
		return "", pkroot.MarkIO(err, "link sst %d to %s", s.Info.ID, path)
	}
	return path, nil
}

// linkStaged hard-links t into the local sst directory.
func (s *sstStore) linkStaged(t engine.StagedTable) (string, error) {
	return linkSST(s.dir, t)
}

// linkAlias hard-links an existing local SST file src under a new table ID.
func (s *sstStore) linkAlias(src string, id sst.ID) (string, error) {
	path := sstPath(s.dir, id)
	if err := os.Link(src, path); err != nil && !errors.Is(err, fs.ErrExist) {
		return "", pkroot.MarkIO(err, "link sst %d to %s", int64(id), path)
	}
	return path, nil
}

// removeLinks removes obsolete local SST hard-links after a table rename.
func (s *sstStore) removeLinks(ctx context.Context, paths map[sst.ID]string) {
	for id, path := range paths {
		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			s.logger.Warn(ctx, "failed to remove the local link of a renamed table",
				mlog.Int64("sstID", int64(id)), mlog.String("path", path), mlog.Err(err))
		}
	}
}

// removeObsolete removes local SST files that left the installed manifest set
// (or orphan downloads from an aborted install), ignoring already-absent files.
func (s *sstStore) removeObsolete(ctx context.Context, paths map[sst.ID]string) {
	if len(paths) == 0 {
		return
	}
	nodeID := paramtable.GetStringNodeID()
	for id, path := range paths {
		if err := os.Remove(path); err != nil {
			if !errors.Is(err, fs.ErrNotExist) {
				s.logger.Warn(ctx, "failed to remove obsolete local primary key index sst",
					mlog.Int64("sstID", int64(id)), mlog.String("path", path), mlog.Err(err))
			}
			continue
		}
		metrics.StreamingNodePKIndexLocalSSTRemovedTotal.WithLabelValues(nodeID).Inc()
	}
}

// diffRemovedPaths returns all entries across sources whose table ID is not in keep.
func diffRemovedPaths(keep map[sst.ID]string, sources ...map[sst.ID]string) map[sst.ID]string {
	var obsolete map[sst.ID]string
	for _, src := range sources {
		for id, path := range src {
			if _, ok := keep[id]; ok {
				continue
			}
			if obsolete == nil {
				obsolete = make(map[sst.ID]string)
			}
			obsolete[id] = path
		}
	}
	return obsolete
}

// version returns the version of the installed manifest, 0 when none is installed.
func (s *sstStore) version() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.installedVersion
}

type installGuard struct {
	checkEpoch           bool
	epoch                uint64
	resetTT              *atomic.Uint64
	keepDownloadsOnError bool
	downloadTimeout      time.Duration
	abortOnCancel        bool
}

// installIfNewer installs the tables of m into eng when m is newer than the
// installed manifest, and retires gens in the same step. local maps the tables
// of this handover to their local files.
//
// It finds the local file of every table of m in this order: local, the
// tables that the store installed before, the sst directory (the links
// survive a restart), and last a download from remote. It downloads outside mu
// and checks the version and reset guard again under it.
func (s *sstStore) installIfNewer(ctx context.Context, eng *engine.Engine, m ManifestView, local map[sst.ID]string, guard installGuard, gens ...engine.Generation) error {
	s.mu.Lock()
	if guard.checkEpoch && s.resetEpoch != guard.epoch {
		s.mu.Unlock()
		return errResetDuringCommit
	}
	if guard.resetTT != nil && m.CheckpointTimeTick < guard.resetTT.Load() {
		s.mu.Unlock()
		return nil
	}
	newer := m.Version > s.installedVersion
	known := make(map[sst.ID]string, len(m.SSTs))
	for _, ref := range m.SSTs {
		if p, ok := s.installedPaths[ref.ID]; ok {
			known[ref.ID] = p
		}
	}
	s.mu.Unlock()

	if !newer {
		return s.retireCovered(ctx, eng, m, local, guard, gens)
	}

	tables := make([]engine.CommittedTable, 0, len(m.SSTs))
	var downloaded map[sst.ID]string
	for _, ref := range m.SSTs {
		dlCtx := ctx
		var dlCancel context.CancelFunc
		if guard.downloadTimeout > 0 {
			dlCtx, dlCancel = context.WithTimeout(ctx, guard.downloadTimeout)
		}
		path, didDownload, err := s.resolveLocal(dlCtx, m.SSTBasePath, ref, local, known)
		dlTimedOut := dlCancel != nil && ctx.Err() == nil && errors.Is(dlCtx.Err(), context.DeadlineExceeded)
		if dlCancel != nil {
			dlCancel()
		}
		if err != nil {
			if dlTimedOut && !errors.Is(err, context.DeadlineExceeded) {
				err = errors.Mark(err, context.DeadlineExceeded)
			}
			s.mu.Lock()
			orphans := s.settleInstallErrorLocked(m, downloaded, guard, err)
			resetDuringCommit := guard.checkEpoch && s.resetEpoch != guard.epoch
			supersededByReset := !resetDuringCommit && guard.resetTT != nil && m.CheckpointTimeTick < guard.resetTT.Load()
			s.mu.Unlock()
			s.removeObsolete(ctx, orphans)
			if resetDuringCommit {
				return errResetDuringCommit
			}
			if supersededByReset {
				return nil
			}
			return err
		}
		if didDownload {
			if downloaded == nil {
				downloaded = make(map[sst.ID]string)
			}
			downloaded[ref.ID] = path
		}
		tables = append(tables, engine.CommittedTable{Info: ref, Path: path})
	}

	s.mu.Lock()
	if guard.checkEpoch && s.resetEpoch != guard.epoch {
		orphans := s.clearDownloadsLocked(downloaded)
		s.mu.Unlock()
		s.removeObsolete(ctx, orphans)
		return errResetDuringCommit
	}
	if guard.resetTT != nil && m.CheckpointTimeTick < guard.resetTT.Load() {
		orphans := s.clearDownloadsLocked(downloaded)
		s.mu.Unlock()
		s.removeObsolete(ctx, orphans)
		return nil
	}
	if m.Version <= s.installedVersion {
		err := s.retireCoveredLocked(ctx, eng, m, gens)
		obsolete := s.clearDownloadsLocked(local, downloaded)
		s.mu.Unlock()
		s.removeObsolete(ctx, obsolete)
		return err
	}
	if guard.abortOnCancel && ctx.Err() != nil {
		orphans := s.clearDownloadsLocked(downloaded)
		s.mu.Unlock()
		s.removeObsolete(ctx, orphans)
		return ctx.Err()
	}
	if err := eng.InstallCommitted(ctx, tables, gens...); err != nil {
		orphans := s.settleInstallErrorLocked(m, downloaded, guard, err)
		s.mu.Unlock()
		s.removeObsolete(ctx, orphans)
		return err
	}
	paths := make(map[sst.ID]string, len(tables))
	for _, t := range tables {
		paths[t.Info.ID] = t.Path
	}
	// Once InstallCommitted returns nil, readers for every table that left the
	// set are already closed and no MultiGet references them. Remove only the
	// exact obsolete files (never scan s.dir, so uncommitted links of an
	// in-flight handover remain untouched).
	obsolete := diffRemovedPaths(paths, s.installedPaths, local, s.retainedDownloads)
	s.installedVersion = m.Version
	s.installedPaths = paths
	s.retainedDownloads = nil
	s.mu.Unlock()
	s.removeObsolete(ctx, obsolete)
	return nil
}

// isResetLocked reports whether guard has been invalidated by a Reset.
// The caller holds s.mu.
func (s *sstStore) isResetLocked(m ManifestView, guard installGuard) bool {
	return (guard.checkEpoch && s.resetEpoch != guard.epoch) ||
		(guard.resetTT != nil && m.CheckpointTimeTick < guard.resetTT.Load())
}

// clearDownloadsLocked clears retainedDownloads and returns every file in
// sources and retainedDownloads that is not in installedPaths.
// The caller holds s.mu.
func (s *sstStore) clearDownloadsLocked(sources ...map[sst.ID]string) map[sst.ID]string {
	all := append(sources, s.retainedDownloads)
	orphans := diffRemovedPaths(s.installedPaths, all...)
	s.retainedDownloads = nil
	return orphans
}

// settleInstallErrorLocked decides whether completed downloads from a failed
// download or InstallCommitted attempt should be retained for retry or deleted,
// returning the obsolete local SST files to remove after releasing s.mu.
// The caller holds s.mu.
func (s *sstStore) settleInstallErrorLocked(m ManifestView, downloaded map[sst.ID]string, guard installGuard, err error) map[sst.ID]string {
	if len(downloaded) == 0 && len(s.retainedDownloads) == 0 {
		return nil
	}
	keep := guard.keepDownloadsOnError &&
		!s.isResetLocked(m, guard) &&
		m.Version > s.installedVersion &&
		!IsFatal(err) &&
		!errors.Is(err, engine.ErrClosed)
	if !keep {
		return s.clearDownloadsLocked(downloaded)
	}
	var stale map[sst.ID]string
	if len(s.retainedDownloads) > 0 {
		wanted := make(map[sst.ID]struct{}, len(m.SSTs))
		for _, ref := range m.SSTs {
			wanted[ref.ID] = struct{}{}
		}
		for id, path := range s.retainedDownloads {
			if _, ok := wanted[id]; ok {
				continue
			}
			delete(s.retainedDownloads, id)
			if _, installed := s.installedPaths[id]; !installed {
				if stale == nil {
					stale = make(map[sst.ID]string)
				}
				stale[id] = path
			}
		}
	}
	for id, path := range downloaded {
		if _, installed := s.installedPaths[id]; installed {
			continue
		}
		if s.retainedDownloads == nil {
			s.retainedDownloads = make(map[sst.ID]string, len(downloaded))
		}
		s.retainedDownloads[id] = path
	}
	return stale
}

// retireCovered drops gens when a newer manifest than m is installed, and
// removes any local hard-links from this handover that are no longer in the
// installed manifest set.
func (s *sstStore) retireCovered(ctx context.Context, eng *engine.Engine, m ManifestView, local map[sst.ID]string, guard installGuard, gens []engine.Generation) error {
	s.mu.Lock()
	if guard.checkEpoch && s.resetEpoch != guard.epoch {
		s.mu.Unlock()
		return errResetDuringCommit
	}
	if len(gens) == 0 && len(local) == 0 && len(s.retainedDownloads) == 0 {
		s.mu.Unlock()
		return nil
	}
	err := s.retireCoveredLocked(ctx, eng, m, gens)
	obsolete := s.clearDownloadsLocked(local)
	s.mu.Unlock()
	s.removeObsolete(ctx, obsolete)
	return err
}

// retireCoveredLocked drops gens when the installed manifest is not older than
// m. m covers gens, and a later version keeps covering what m covers, so the
// installed tables hold the data of gens. Without the drop, gens stay frozen,
// and the next handover sends their committed tables again. The caller holds mu.
func (s *sstStore) retireCoveredLocked(ctx context.Context, eng *engine.Engine, m ManifestView, gens []engine.Generation) error {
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

// resolveLocal returns the local file of table ref and whether this call
// downloaded it from remote storage. A file in the sst dir is reused when its
// size matches the manifest, else it is replaced by a download. The paths of
// local and known were installed by this process under the same table ID, so
// they are reused without a size check.
func (s *sstStore) resolveLocal(ctx context.Context, basePath string, ref sst.Info, local, known map[sst.ID]string) (string, bool, error) {
	id := ref.ID
	if p, ok := local[id]; ok {
		return p, false, nil
	}
	if p, ok := known[id]; ok {
		return p, false, nil
	}
	path := sstPath(s.dir, id)
	fi, err := os.Stat(path)
	switch {
	case err == nil && fi.Size() == ref.Size:
		return path, false, nil
	case err == nil:
		s.logger.Warn(ctx, "a local committed primary key index table has the wrong size, downloading it again",
			mlog.Int64("sstID", int64(id)), mlog.Int64("localSize", fi.Size()), mlog.Int64("size", ref.Size))
		if err := os.Remove(path); err != nil {
			return "", false, pkroot.MarkIO(err, "remove local sst %s", path)
		}
	case !os.IsNotExist(err):
		return "", false, pkroot.MarkIO(err, "stat local sst %s", path)
	}
	if err := os.MkdirAll(s.dir, 0o755); err != nil {
		return "", false, pkroot.MarkIO(err, "create sst dir %s", s.dir)
	}
	if err := s.remote.DownloadFile(ctx, pkroot.SSTKey(basePath, int64(id)), path); err != nil {
		// DownloadFile renames the temp file into place before calling syncDir.
		// If syncDir fails, remove the unsynced file so it is never left untracked.
		if rmErr := os.Remove(path); rmErr != nil && !os.IsNotExist(rmErr) {
			s.logger.Warn(ctx, "failed to remove unsynced primary key index sst after download error",
				mlog.String("path", path), mlog.Err(rmErr))
		}
		return "", false, err
	}
	s.logger.Info(ctx, "downloaded a committed primary key index table", mlog.Int64("sstID", int64(id)))
	return path, true, nil
}

// reconcileDir removes the files of the sst dir that the manifest does not
// list: tables that a compaction replaced, and temporary files of downloads
// that did not finish.
func (s *sstStore) reconcileDir(ctx context.Context, view *ManifestView) error {
	ents, err := os.ReadDir(s.dir)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return pkroot.MarkIO(err, "list sst dir %s", s.dir)
	}
	listed := make(map[string]struct{}, len(view.SSTs))
	for _, ref := range view.SSTs {
		listed[filepath.Base(sstPath(s.dir, ref.ID))] = struct{}{}
	}
	for _, ent := range ents {
		name := ent.Name()
		if _, ok := listed[name]; ok {
			continue
		}
		path := filepath.Join(s.dir, name)
		if err := os.RemoveAll(path); err != nil {
			return pkroot.MarkIO(err, "remove %s", path)
		}
		s.logger.Info(ctx, "removed a local file the primary key index manifest does not list", mlog.String("file", name))
	}
	return nil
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
