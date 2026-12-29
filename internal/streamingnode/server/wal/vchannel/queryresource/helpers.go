package queryresource

import (
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/growingruntime"
	"github.com/milvus-io/milvus/internal/views/qviews"
)

var defaultQueryRuntimeBuilders = []QueryRuntimeModuleBuilder{NewGrowingRuntimeModuleBuilder(nil)}

func defaultQueryRuntimeModuleBuilders(builders []QueryRuntimeModuleBuilder) []QueryRuntimeModuleBuilder {
	if len(builders) == 0 {
		return defaultQueryRuntimeBuilders
	}
	return append([]QueryRuntimeModuleBuilder(nil), builders...)
}

func minQueryViewReleaseTarget(refs map[qviews.QueryViewKey]queryViewRef) (qviews.DataVersion, int64, bool) {
	var min qviews.DataVersion
	var required int64
	ok := false
	for key, ref := range refs {
		version := key.QueryViewVersion.DataVersion
		if !ok || min.GT(version) {
			min = version
			required = ref.meta.GetRequiredStreamingVersion()
			ok = true
		} else if min.EQ(version) {
			required = max(required, ref.meta.GetRequiredStreamingVersion())
		}
	}
	return min, required, ok
}

func cancelTask(task *scheduledBuild) {
	if task != nil {
		task.Cancel()
	}
}

type growingRuntimeModuleBuilder struct {
	builder growingruntime.Builder
}

func NewGrowingRuntimeModuleBuilder(builder growingruntime.Builder) QueryRuntimeModuleBuilder {
	if builder == nil {
		builder = growingruntime.SnapshotBuilder{}
	}
	return growingRuntimeModuleBuilder{builder: builder}
}

func (b growingRuntimeModuleBuilder) NewRuntime() (QueryRuntimeModule, error) {
	return b.builder.NewRuntime()
}
