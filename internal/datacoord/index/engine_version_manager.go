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

package index

import (
	"context"
	"math"
	"strconv"
	"strings"

	"github.com/blang/semver/v4"
	"github.com/samber/lo"
	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
)

// IndexEngineVersionManager manages the index engine versions reported by all QueryNodes in the cluster.
//
// Each QueryNode registers its supported index version range [MinimalIndexVersion, CurrentIndexVersion]
// in its session. This manager aggregates versions from all QNs to determine cluster-wide compatibility:
//
//   - GetCurrent*Version(): Returns MIN of all QNs' CurrentIndexVersion.
//     This is the highest version that ALL QueryNodes can load.
//     Used when building new indexes to ensure all QNs can load them (rolling upgrade safe).
//
//   - GetMinimal*Version(): Returns MAX of all QNs' MinimalIndexVersion.
//     This is the lowest version that ANY QueryNode requires.
//     Indexes below this version may fail to load on some QNs.
//     TODO: This is not currently used in the codebase, could be used to check if the index is of too old to
//     load on any query nodes.
//
// Vector index versions come from knowhere library, while scalar index versions are defined by Milvus.
type IndexEngineVersionManager interface {
	Startup(sessions map[string]*sessionutil.Session)
	AddNode(session *sessionutil.Session)
	RemoveNode(session *sessionutil.Session)
	Update(session *sessionutil.Session)
	GetClusterMinIndexStorePathVersion() indexpb.IndexStorePathVersion

	// Vector index version methods (from knowhere library)
	GetCurrentIndexEngineVersion() int32
	GetMinimalIndexEngineVersion() int32

	// Maximum version methods
	GetMaximumIndexEngineVersion() int32
	GetMaximumScalarIndexEngineVersion() int32

	// Scalar index version methods (Milvus-defined)
	GetCurrentScalarIndexEngineVersion() int32
	GetMinimalScalarIndexEngineVersion() int32

	// Resolve methods: compute final build version considering target override and max clamp
	ResolveVecIndexVersion() int32
	ResolveScalarIndexVersion() int32
	ResolveIndexVersionConditions(ctx context.Context) (vector, scalar IndexVersionCondition)

	GetIndexNonEncoding() bool

	GetMinimalSessionVer() semver.Version
}

type VersionManagerImpl struct {
	mu                  lock.Mutex
	versions            map[int64]sessionutil.IndexEngineVersion
	scalarIndexVersions map[int64]sessionutil.IndexEngineVersion
	indexNonEncoding    map[int64]bool
	sessionVersion      map[int64]semver.Version
}

func NewIndexEngineVersionManager() IndexEngineVersionManager {
	return &VersionManagerImpl{
		versions:            map[int64]sessionutil.IndexEngineVersion{},
		scalarIndexVersions: map[int64]sessionutil.IndexEngineVersion{},
		indexNonEncoding:    map[int64]bool{},
		sessionVersion:      map[int64]semver.Version{},
	}
}

func (m *VersionManagerImpl) Startup(sessions map[string]*sessionutil.Session) {
	m.mu.Lock()
	defer m.mu.Unlock()

	sessionMap := lo.MapKeys(sessions, func(session *sessionutil.Session, _ string) int64 {
		return session.ServerID
	})

	// clean offline nodes
	for sessionID := range m.versions {
		if _, ok := sessionMap[sessionID]; !ok {
			m.removeNodeByID(sessionID)
		}
	}

	// deal with new online nodes
	for _, session := range sessions {
		m.addOrUpdate(session)
	}
}

func (m *VersionManagerImpl) AddNode(session *sessionutil.Session) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.addOrUpdate(session)
}

func (m *VersionManagerImpl) RemoveNode(session *sessionutil.Session) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.removeNodeByID(session.ServerID)
}

func (m *VersionManagerImpl) removeNodeByID(sessionID int64) {
	delete(m.versions, sessionID)
	delete(m.scalarIndexVersions, sessionID)
	delete(m.indexNonEncoding, sessionID)
	delete(m.sessionVersion, sessionID)
}

func (m *VersionManagerImpl) Update(session *sessionutil.Session) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.addOrUpdate(session)
}

// configuredIndexStorePathVersion parses dataCoord.index.storePathVersion. Only the two layouts
// the enum defines are accepted; anything else (including a malformed value, which the paramtable
// getters silently coerce to 0) falls back to the legacy layout and is logged, so an operator typo
// is visible instead of being read as an opt-in.
func configuredIndexStorePathVersion() indexpb.IndexStorePathVersion {
	raw := Params.DataCoordCfg.IndexStorePathVersion.GetValue()
	parsed, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 32)
	if err == nil {
		switch version := indexpb.IndexStorePathVersion(parsed); version {
		case indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_BUILD_ROOTED,
			indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED:
			return version
		}
	}
	mlog.RatedWarn(context.TODO(), rate.Limit(60), "unsupported dataCoord.index.storePathVersion, falling back to the legacy index layout",
		mlog.String("value", raw))
	return indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_BUILD_ROOTED
}

// GetClusterMinIndexStorePathVersion returns the index file layout to use for new index builds.
//
// COLLECTION_ROOTED requires BOTH:
//   - the operator to opt in via dataCoord.index.storePathVersion, because a binary older than
//     this one cannot read that layout and the opt-in is what gives up rollback compatibility;
//   - no QueryNode to still report an older release line, because QueryNodes rebuild the remote
//     index prefix themselves (storage/FileManager.h GetRemoteIndexObjectPrefix), so an older one
//     would look for the files under the legacy layout. The comparison below is against the
//     version each QueryNode publishes in its session, which is the compile-time common.Version
//     constant, so it only separates release lines (2.6.x vs 3.0.x): two binaries on the same
//     line report the identical version and cannot be told apart here.
//
// Falling back to BUILD_ROOTED is always safe: the layout is recorded per SegmentIndex, so
// records built earlier keep being read and GC'd under the layout they were built with.
func (m *VersionManagerImpl) GetClusterMinIndexStorePathVersion() indexpb.IndexStorePathVersion {
	if configuredIndexStorePathVersion() != indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED {
		return indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_BUILD_ROOTED
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if len(m.sessionVersion) == 0 {
		return indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_BUILD_ROOTED
	}
	for _, version := range m.sessionVersion {
		if version.LT(common.Version) {
			return indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_BUILD_ROOTED
		}
	}
	return indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED
}

func (m *VersionManagerImpl) addOrUpdate(session *sessionutil.Session) {
	mlog.Info(context.TODO(), "addOrUpdate version", mlog.Int64("nodeId", session.ServerID),
		mlog.String("sessionVersion", session.Version.String()),
		mlog.Int32("minimal", session.IndexEngineVersion.MinimalIndexVersion),
		mlog.Int32("current", session.IndexEngineVersion.CurrentIndexVersion),
		mlog.Int32("maximum", session.IndexEngineVersion.MaximumIndexVersion),
		mlog.Int32("currentScalar", session.ScalarIndexEngineVersion.CurrentIndexVersion),
		mlog.Int32("maximumScalar", session.ScalarIndexEngineVersion.MaximumIndexVersion))
	m.versions[session.ServerID] = session.IndexEngineVersion
	m.scalarIndexVersions[session.ServerID] = session.ScalarIndexEngineVersion
	m.indexNonEncoding[session.ServerID] = session.IndexNonEncoding
	m.sessionVersion[session.ServerID] = session.Version
}

func (m *VersionManagerImpl) GetCurrentIndexEngineVersion() int32 {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.getCurrentVersion()
}

func (m *VersionManagerImpl) getCurrentVersion() int32 {
	if len(m.versions) == 0 {
		return noSessionVersion(func() int32 { return segcore.GetIndexEngineInfo().CurrentIndexVersion })
	}

	current := int32(math.MaxInt32)
	for _, version := range m.versions {
		if version.CurrentIndexVersion < current {
			current = version.CurrentIndexVersion
		}
	}
	return current
}

func (m *VersionManagerImpl) GetMinimalIndexEngineVersion() int32 {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.getMinimalVersion()
}

func (m *VersionManagerImpl) getMinimalVersion() int32 {
	if len(m.versions) == 0 {
		// The same assumption noSessionVersion makes for the current and
		// maximum versions covers the lower bound too: a QueryNode started
		// later runs this image, so an override below what this image's
		// segcore can load is clamped up rather than built.
		return noSessionVersion(func() int32 { return segcore.GetIndexEngineInfo().MinIndexVersion })
	}

	minimal := int32(0)
	for _, version := range m.versions {
		if version.MinimalIndexVersion > minimal {
			minimal = version.MinimalIndexVersion
		}
	}
	return minimal
}

func (m *VersionManagerImpl) GetCurrentScalarIndexEngineVersion() int32 {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.getCurrentScalarVersion()
}

func (m *VersionManagerImpl) getCurrentScalarVersion() int32 {
	if len(m.scalarIndexVersions) == 0 {
		return noSessionVersion(func() int32 { return common.CurrentScalarIndexEngineVersion })
	}

	current := int32(math.MaxInt32)
	for _, version := range m.scalarIndexVersions {
		if version.CurrentIndexVersion < current {
			current = version.CurrentIndexVersion
		}
	}
	return current
}

func (m *VersionManagerImpl) GetMinimalScalarIndexEngineVersion() int32 {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.getMinimalScalarVersion()
}

func (m *VersionManagerImpl) getMinimalScalarVersion() int32 {
	if len(m.scalarIndexVersions) == 0 {
		return 0
	}

	minimal := int32(0)
	for _, version := range m.scalarIndexVersions {
		if version.MinimalIndexVersion > minimal {
			minimal = version.MinimalIndexVersion
		}
	}
	return minimal
}

func (m *VersionManagerImpl) GetMaximumIndexEngineVersion() int32 {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.getMaximumVersion()
}

func (m *VersionManagerImpl) getMaximumVersion() int32 {
	// The highest version this image can LOAD, which is what an upper bound
	// asks for and is not the same as the version it builds at. A registered
	// QueryNode is read as max(Current, Maximum) below, so answering with the
	// current version alone would make the same image bound an operator's
	// target lower with no session than with one, and clamp index builds
	// during a restart to a version this very image can read past.
	return getMaximumVersionFrom(m.versions, func() int32 {
		info := segcore.GetIndexEngineInfo()
		return max(info.CurrentIndexVersion, info.MaxIndexVersion)
	})
}

func (m *VersionManagerImpl) GetMaximumScalarIndexEngineVersion() int32 {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.getMaximumScalarVersion()
}

func (m *VersionManagerImpl) getMaximumScalarVersion() int32 {
	// As getMaximumVersion: the bound with no session is what this image can
	// LOAD, which is how a registered node is read too.
	return getMaximumVersionFrom(m.scalarIndexVersions, func() int32 {
		return max(common.CurrentScalarIndexEngineVersion, common.MaximumScalarIndexEngineVersion)
	})
}

// noSessionVersion is the current index engine version with no QueryNode
// session registered, given the version compiled into this coordinator.
//
// A stock binary answers 0, as it always has. The current version is the MIN
// over every QueryNode's, the highest version all of them can load, and with
// none registered there is nothing to take a minimum of: datacoord coming up
// before any QueryNode is ordinary during a full restart or a rolling upgrade,
// and an index or compaction output built in that window with this
// coordinator's own version could not be loaded by an older QueryNode that
// registers afterwards. Zero is the answer that assumes nothing.
//
// With a form installed (extension.FormInstalled) the answer is the version
// compiled into the coordinator. Such a deployment rolls every role from one
// image, so a QueryNode started later runs this same version, and it loads
// collections on demand, where version 0 costs it something: knowhere reads 0
// as "only DISKANN loads off disk" and misroutes other disk indexes onto the
// in-memory path. The same assumption sets the ceiling with no session
// (getMaximumVersionFrom), so an operator override above it is clamped rather
// than written into index builds nothing can load. If the assumption is wrong
// - a QueryNode on an older image joins - its session replaces both figures
// the moment it registers, and the answers become cluster-wide again.
//
// compiledIn is called only on that path; see getMaximumVersionFrom.
func noSessionVersion(compiledIn func() int32) int32 {
	if extension.FormInstalled() {
		return compiledIn()
	}
	return 0
}

// getMaximumVersionFrom returns the highest index version every registered
// QueryNode can load. compiledIn is the answer when none is registered and a
// form is installed: the version this coordinator's own image can load. A
// stock binary keeps the unbounded MaxInt32 it always had.
//
// The bound is the same assumption noSessionVersion makes with no session -- a
// QueryNode started later runs this image -- and it has a consequence worth
// stating, because it is the whole point of returning it here. This is the
// ceiling clampVersion applies to dataCoord.targetVecIndexVersion and
// dataCoord.targetScalarIndexVersion, so an operator override above what this
// image can load is clamped down to it (with the rate-limited warning) instead
// of being written into index builds unchecked. An unbounded MaxInt32 makes
// the clamp a no-op precisely when there is no QueryNode to disprove the
// override, which is what a stock binary does and keeps doing.
//
// compiledIn is called only when it is the answer. Asking this image for its
// version is three cgo calls, made under the manager's lock and for every
// segment index a compaction checks (ResolveVecIndexVersion), while the answer
// almost always comes from the registered sessions instead.
func getMaximumVersionFrom(versions map[int64]sessionutil.IndexEngineVersion, compiledIn func() int32) int32 {
	if len(versions) == 0 {
		if extension.FormInstalled() {
			return compiledIn()
		}
		return math.MaxInt32
	}

	maximum := int32(math.MaxInt32)
	for _, version := range versions {
		// Old QueryNodes do not report MaximumIndexVersion. In that case, use
		// CurrentIndexVersion as the conservative upper bound; maxVersion should
		// never be lower than the current version that the node already supports.
		maxVersion := max(version.CurrentIndexVersion, version.MaximumIndexVersion)
		if maxVersion == 0 {
			continue
		}
		if maxVersion < maximum {
			maximum = maxVersion
		}
	}
	return maximum
}

// clampVersion clamps v into [minV, maxV], logging a rate-limited warning on each adjustment.
func clampVersion(ctx context.Context, v, minV, maxV int32, name string) int32 {
	if v < minV {
		mlog.RatedWarn(ctx, rate.Limit(60), name+" below cluster minimum, clamping",
			mlog.Int32("target", v), mlog.Int32("minimum", minV))
		v = minV
	}
	if v > maxV {
		mlog.RatedWarn(ctx, rate.Limit(60), name+" exceeds cluster maximum, clamping",
			mlog.Int32("target", v), mlog.Int32("maximum", maxV))
		v = maxV
	}
	return v
}

type IndexVersionMode string

const (
	IndexVersionAbsent  IndexVersionMode = "ABSENT"
	IndexVersionAtLeast IndexVersionMode = "AT_LEAST"
	IndexVersionExact   IndexVersionMode = "EXACT"
)

type IndexVersionCondition struct {
	Mode    IndexVersionMode
	Version int32
}

func (c IndexVersionCondition) ViolatedBy(version int32) bool {
	switch c.Mode {
	case IndexVersionAtLeast:
		return version < c.Version
	case IndexVersionExact:
		return version != c.Version
	default:
		return false
	}
}

func indexVersionMode(configured int64, force, auto bool) IndexVersionMode {
	if force && configured != -1 {
		return IndexVersionExact
	}
	if auto {
		return IndexVersionAtLeast
	}
	return IndexVersionAbsent
}

// ResolveIndexVersionConditions derives both maintenance axes from the same
// QueryNode sessions and uses each sampled override for both mode and version.
func (m *VersionManagerImpl) ResolveIndexVersionConditions(ctx context.Context) (vector, scalar IndexVersionCondition) {
	cfg := &Params.DataCoordCfg
	auto := cfg.AutoUpgradeSegmentIndex.GetAsBool()
	vecTarget := cfg.TargetVecIndexVersion.GetAsInt64()
	scalarTarget := cfg.TargetScalarIndexVersion.GetAsInt64()
	vector.Mode = indexVersionMode(vecTarget, cfg.ForceRebuildSegmentIndex.GetAsBool(), auto)
	scalar.Mode = indexVersionMode(scalarTarget, cfg.ForceRebuildScalarSegmentIndex.GetAsBool(), auto)
	if vector.Mode == IndexVersionAbsent && scalar.Mode == IndexVersionAbsent {
		return vector, scalar
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if vector.Mode != IndexVersionAbsent {
		vector.Version = m.resolveVectorIndexVersion(ctx, vecTarget, vector.Mode == IndexVersionExact)
	}
	if scalar.Mode != IndexVersionAbsent {
		scalar.Version = m.resolveScalarIndexVersion(ctx, scalarTarget, scalar.Mode == IndexVersionExact)
	}
	return vector, scalar
}

func (m *VersionManagerImpl) ResolveVecIndexVersion() int32 {
	cfg := &Params.DataCoordCfg
	configured, force := cfg.TargetVecIndexVersion.GetAsInt64(), cfg.ForceRebuildSegmentIndex.GetAsBool()
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.resolveVectorIndexVersion(context.TODO(), configured, force)
}

func (m *VersionManagerImpl) ResolveScalarIndexVersion() int32 {
	cfg := &Params.DataCoordCfg
	configured, force := cfg.TargetScalarIndexVersion.GetAsInt64(), cfg.ForceRebuildScalarSegmentIndex.GetAsBool()
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.resolveScalarIndexVersion(context.TODO(), configured, force)
}

func (m *VersionManagerImpl) resolveVectorIndexVersion(ctx context.Context, configured int64, force bool) int32 {
	return resolveIndexVersion(ctx, configured, force, m.getCurrentVersion(), m.getMinimalVersion(), m.getMaximumVersion(), "targetVecIndexVersion")
}

func (m *VersionManagerImpl) resolveScalarIndexVersion(ctx context.Context, configured int64, force bool) int32 {
	return resolveIndexVersion(ctx, configured, force, m.getCurrentScalarVersion(), m.getMinimalScalarVersion(), m.getMaximumScalarVersion(), "targetScalarIndexVersion")
}

func resolveIndexVersion(ctx context.Context, configured int64, force bool, current, minimal, maximum int32, name string) int32 {
	version := current
	if configured != -1 {
		if force {
			version = int32(configured)
		} else {
			version = max(current, int32(configured))
		}
	}
	return clampVersion(ctx, version, minimal, maximum, name)
}

func (m *VersionManagerImpl) GetIndexNonEncoding() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.indexNonEncoding) == 0 {
		mlog.Info(context.TODO(), "indexNonEncoding map is empty")
		// by default, we fall back to old index format for safety
		return false
	}
	noneEncoding := true
	for _, encoding := range m.indexNonEncoding {
		noneEncoding = noneEncoding && encoding
	}
	return noneEncoding
}

func (m *VersionManagerImpl) GetMinimalSessionVer() semver.Version {
	m.mu.Lock()
	defer m.mu.Unlock()

	minVer := semver.Version{}
	first := true
	for _, version := range m.sessionVersion {
		if first {
			minVer = version
			first = false
		} else if version.LT(minVer) {
			minVer = version
		}
	}
	return minVer
}
