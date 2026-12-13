package fileresource

import (
	"context"
	"sync"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/analyzer"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ResourceFetcher fetches a requested batch by IDs or names (never both).
// The result must contain every requested resource; errors return no partial list.
type ResourceFetcher func(context.Context, []int64, []string) ([]*internalpb.FileResourceInfo, error)

var analyzerResources struct {
	sync.RWMutex
	manager *AnalyzerResourceManager
}

// SetResourceFetcher installs the process-wide analyzer resource manager,
// independently of legacy Sync modes. Installation happens before consumers
// start; replacing it requires the previous consumers to have stopped.
func SetResourceFetcher(downloader storage.ChunkManager, fetch ResourceFetcher) {
	analyzerResources.Lock()
	defer analyzerResources.Unlock()
	if analyzerResources.manager != nil {
		analyzerResources.manager.Close()
	}
	analyzerResources.manager = nil
	if fetch != nil {
		analyzerResources.manager = NewAnalyzerResourceManager(downloader, fetch)
	}
}

func IsPullEnabled() bool {
	analyzerResources.RLock()
	defer analyzerResources.RUnlock()
	return analyzerResources.manager != nil
}

// CloseAnalyzerResourceManager releases idle files at server shutdown. Active
// consumers keep their files until they release their references.
func CloseAnalyzerResourceManager() {
	analyzerResources.RLock()
	defer analyzerResources.RUnlock()
	if analyzerResources.manager != nil {
		analyzerResources.manager.Close()
	}
}

// Acquire uses the shared manager for analyzer validation, execution and runner
// construction. Nodes without a manager retain their legacy resource bindings.
func Acquire(ctx context.Context, ids []int64, params ...string) (*Resources, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	analyzerResources.RLock()
	manager := analyzerResources.manager
	analyzerResources.RUnlock()
	if manager == nil {
		return &Resources{}, nil
	}
	return manager.Acquire(ctx, ids, params...)
}

// AcquireAdmitted pins the stored bindings while native validation determines which are still used.
func AcquireAdmitted(ctx context.Context, bindings []*internalpb.FileResourceInfo) (*Resources, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	analyzerResources.RLock()
	manager := analyzerResources.manager
	analyzerResources.RUnlock()
	resources := &Resources{}
	storageName := ""
	var err error
	if manager != nil {
		ids := lo.Map(bindings, func(info *internalpb.FileResourceInfo, _ int) int64 { return info.GetId() })
		resources, err = manager.acquireResources(ctx, ids, nil)
		if err != nil {
			return nil, err
		}
		storageName = demandStorageName
	}
	resources.validationExtra, err = analyzer.BuildExtraResourceInfo(storageName, bindings)
	if err != nil {
		resources.Close()
		return nil, err
	}
	return resources, nil
}

// AcquireNamed resolves the current resource identity before sharing its download.
// Name lookups are deliberately not cached across Add/Remove operations.
func AcquireNamed(ctx context.Context, name string) (*Resources, error) {
	analyzerResources.RLock()
	manager := analyzerResources.manager
	analyzerResources.RUnlock()
	if manager == nil {
		return nil, merr.WrapErrServiceNotReadyMsg("resource fetcher is not installed")
	}
	return manager.acquireResources(ctx, nil, map[string]struct{}{name: {}})
}
