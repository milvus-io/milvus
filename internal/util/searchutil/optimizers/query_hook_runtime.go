package optimizers

import (
	"context"
	"strings"
	"sync/atomic"

	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type inFilterHookHolder struct {
	hook extension.InFilterQueryHook
}

var activeInFilterHook atomic.Pointer[inFilterHookHolder]

// ActiveInFilterHook returns the active in-filter policy hook initialized via
// InitQueryHook.
func ActiveInFilterHook() extension.InFilterQueryHook {
	if h := activeInFilterHook.Load(); h != nil && h.hook != nil {
		return h.hook
	}
	return nil
}

// SetActiveInFilterHookForTest overrides the active in-filter policy hook in tests.
func SetActiveInFilterHookForTest(hook extension.InFilterQueryHook) {
	if hook == nil {
		activeInFilterHook.Store(nil)
		return
	}
	activeInFilterHook.Store(&inFilterHookHolder{hook: hook})
}

// LoadQueryHook shares the same plugin/compiled-hook policy between the legacy
// QueryNode delegator and Proxy's QueryViewClient.
func LoadQueryHook() (QueryHook, error) {
	path := paramtable.Get().QueryNodeCfg.SoPath.GetValue()
	if compiled := extension.InstalledQueryHook(); compiled != nil {
		if path != "" {
			mlog.Warn(context.TODO(), "queryNode.soPath is ignored, a query hook is compiled into this binary", mlog.String("so_path", path))
		}
		return compiled, nil
	}
	if path == "" {
		return nil, merr.WrapErrServiceInternalMsg("fail to set the plugin path")
	}
	return hookutil.LoadPlugin[QueryHook](path, "QueryNodePlugin")
}

func InitQueryHook(hook QueryHook) error {
	inFilterHook, isInFilter := hook.(extension.InFilterQueryHook)
	autoIndexEnabled := paramtable.Get().AutoIndexConfig.Enable.GetAsBool()
	if err := hook.Init(paramtable.Get().AutoIndexConfig.AutoIndexSearchConfig.GetValue()); err != nil {
		if isInFilter && !autoIndexEnabled {
			activeInFilterHook.Store(&inFilterHookHolder{hook: inFilterHook})
		} else {
			activeInFilterHook.Store(nil)
		}
		return merr.Wrap(err, "fail to init configs for the hook")
	}
	if err := hook.InitTuningConfig(paramtable.Get().AutoIndexConfig.AutoIndexTuningConfig.GetValue()); err != nil {
		if isInFilter && !autoIndexEnabled {
			activeInFilterHook.Store(&inFilterHookHolder{hook: inFilterHook})
		} else {
			activeInFilterHook.Store(nil)
		}
		return merr.Wrap(err, "fail to init tuning configs for the hook")
	}
	if isInFilter {
		activeInFilterHook.Store(&inFilterHookHolder{hook: inFilterHook})
	} else {
		activeInFilterHook.Store(nil)
	}
	return nil
}

// WatchQueryHook follows the same dynamic settings in both execution hosts.
// The host owns the returned unregister function and a distinct handler name.
func WatchQueryHook(ctx context.Context, hook QueryHook, name string) func() {
	params := paramtable.Get()
	searchKey := params.AutoIndexConfig.AutoIndexSearchConfig.Key
	tuningPrefix := params.AutoIndexConfig.AutoIndexTuningConfig.KeyPrefix
	search := config.NewHandler(name, func(event *config.Event) {
		if hook != nil {
			if err := hook.Init(event.Value); err != nil {
				mlog.Error(ctx, "failed to refresh hook config", mlog.Err(err))
			} else if inFilterHook, ok := hook.(extension.InFilterQueryHook); ok {
				activeInFilterHook.Store(&inFilterHookHolder{hook: inFilterHook})
			}
		}
	})
	tuning := config.NewHandler(name+"2", func(event *config.Event) {
		if hook == nil || !strings.HasPrefix(event.Key, tuningPrefix) {
			return
		}
		key := strings.TrimPrefix(event.Key, tuningPrefix)
		var err error
		switch event.EventType {
		case config.CreateType, config.UpdateType:
			err = hook.InitTuningConfig(map[string]string{key: event.Value})
		case config.DeleteType:
			err = hook.DeleteTuningConfig(key)
		}
		if err != nil {
			mlog.Warn(ctx, "failed to refresh hook tuning config", mlog.Err(err))
		}
	})
	params.Watch(searchKey, search)
	params.WatchKeyPrefix(tuningPrefix, tuning)
	return func() {
		params.Unwatch(searchKey, search)
		params.Unwatch(tuningPrefix, tuning)
	}
}
