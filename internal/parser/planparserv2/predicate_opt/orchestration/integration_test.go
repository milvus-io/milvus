package orchestration

import (
	"bytes"
	"strings"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type logBuffer struct{ bytes.Buffer }

func (*logBuffer) Sync() error { return nil }

func TestApplyRetainsAndReportsFailures(t *testing.T) {
	logs := &logBuffer{}
	logger, props, err := mlog.InitLoggerWithWriteSyncer(&mlog.Config{
		Level: "warn", Format: "text", DisableCaller: true,
		DisableTimestamp: true, DisableStacktrace: true,
	}, logs)
	require.NoError(t, err)
	oldLogger, oldLevel := mlog.L(), mlog.GetAtomicLevel()
	mlog.ReplaceGlobals(logger, props)
	originalLimiter := failureLogLimiter
	failureLogLimiter = rate.NewLimiter(1, 1)
	t.Cleanup(func() {
		mlog.ReplaceGlobals(oldLogger, &mlog.ZapProperties{Level: oldLevel})
		failureLogLimiter = originalLimiter
	})
	source := &planpb.Expr{}
	partial := &planpb.Expr{}
	var result *planpb.Expr
	var failure error
	patch := mockey.Mock(Optimize).To(func(*planpb.Expr, *typeutil.SchemaHelper, func(*planpb.Expr) error) (*planpb.Expr, error) {
		return result, failure
	}).Build()
	defer patch.UnPatch()

	const failureMessage = "built-in predicate optimization failed; retaining original"
	result, failure = partial, errors.New("sensitive predicate")
	require.Same(t, source, Apply(source, nil, nil))
	require.NotContains(t, logs.String(), "sensitive predicate")
	result, failure = nil, nil
	require.Same(t, source, Apply(source, nil, nil))
	require.Equal(t, 1, strings.Count(logs.String(), failureMessage))

	result = partial
	require.Same(t, partial, Apply(source, nil, nil))
	require.Equal(t, 1, strings.Count(logs.String(), failureMessage))
}
