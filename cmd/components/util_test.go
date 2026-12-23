package components

import (
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
)

func TestExitWithTimeout(t *testing.T) {
	stopErr := errors.New("stop error")
	for _, tc := range []struct {
		name        string
		stopDelay   time.Duration
		stopErr     error
		blockStop   bool
		blockDump   bool
		wantErr     error
		wantElapsed time.Duration
		wantCalls   []string
	}{
		{name: "stop succeeds"},
		{name: "stop fails", stopErr: stopErr, wantErr: stopErr},
		{
			name: "stop succeeds during dump", stopDelay: 2 * time.Second, blockDump: true,
			wantElapsed: 2 * time.Second, wantCalls: []string{"dump"},
		},
		{
			name: "stop fails during dump", stopDelay: 2 * time.Second, stopErr: stopErr, blockDump: true,
			wantErr: stopErr, wantElapsed: 2 * time.Second, wantCalls: []string{"dump"},
		},
		{
			name: "dump finishes before stop", blockStop: true,
			wantErr: errStopTimeout, wantElapsed: time.Second,
			wantCalls: []string{"dump", "revoke", "cleanup", "exit"},
		},
		{
			name: "dump and stop both block", blockStop: true, blockDump: true,
			wantErr: errStopTimeout, wantElapsed: 4 * time.Second,
			wantCalls: []string{"dump", "revoke", "cleanup", "exit"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				calls := make(chan string, 8)
				dump := mockey.Mock(dumpPprof).To(func() {
					calls <- "dump"
					if tc.blockDump {
						<-release
					}
				}).Build()
				defer dump.UnPatch()
				revoke := mockey.Mock(sessionutil.RevokeLeasesBeforeExit).To(func(timeout time.Duration) {
					assert.Equal(t, time.Second, timeout)
					calls <- "revoke"
				}).Build()
				defer revoke.UnPatch()
				cleanup := mockey.Mock(mlog.Cleanup).To(func() { calls <- "cleanup" }).Build()
				defer cleanup.UnPatch()
				originalExit := forceExit
				forceExit = func(code int) {
					assert.Equal(t, 1, code)
					calls <- "exit"
				}
				defer func() { forceExit = originalExit }()
				defer func() {
					close(release)
					synctest.Wait()
				}()

				start := time.Now()
				err := exitWhenStopTimeout(func() error {
					if tc.blockStop {
						<-release
					}
					time.Sleep(tc.stopDelay)
					return tc.stopErr
				}, time.Second)

				assert.ErrorIs(t, err, tc.wantErr)
				assert.Equal(t, tc.wantElapsed, time.Since(start))
				synctest.Wait()
				var got []string
				for len(calls) > 0 {
					got = append(got, <-calls)
				}
				assert.Equal(t, tc.wantCalls, got)
			})
		})
	}
}

func TestExitWithTimeout_ConcurrentTimeoutsDeduplicateDump(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		releaseDump1 := make(chan struct{})
		releaseDump2 := make(chan struct{})
		releaseBlockedStop := make(chan struct{})
		var closePhase1 sync.Once
		unblockPhase1 := func() {
			closePhase1.Do(func() {
				close(releaseDump1)
				close(releaseBlockedStop)
			})
		}
		var dumpCalls atomic.Int32
		var exitCalls atomic.Int32
		var revokeCalls atomic.Int32

		dump := mockey.Mock(dumpPprof).To(func() {
			if dumpCalls.Add(1) == 1 {
				<-releaseDump1
				return
			}
			<-releaseDump2
		}).Build()
		defer dump.UnPatch()
		revoke := mockey.Mock(sessionutil.RevokeLeasesBeforeExit).To(func(timeout time.Duration) {
			assert.Equal(t, time.Second, timeout)
			revokeCalls.Add(1)
		}).Build()
		defer revoke.UnPatch()
		cleanup := mockey.Mock(mlog.Cleanup).Return().Build()
		defer cleanup.UnPatch()
		originalExit := forceExit
		forceExit = func(code int) {
			assert.Equal(t, 1, code)
			exitCalls.Add(1)
		}
		defer func() { forceExit = originalExit }()
		defer func() {
			unblockPhase1()
			close(releaseDump2)
			synctest.Wait()
		}()

		errCh1 := make(chan error, 1)
		errCh2 := make(chan error, 1)
		go func() {
			errCh1 <- exitWhenStopTimeout(func() error {
				time.Sleep(2 * time.Second)
				return nil
			}, time.Second)
		}()
		go func() {
			errCh2 <- exitWhenStopTimeout(func() error {
				<-releaseBlockedStop
				return nil
			}, time.Second)
		}()

		require.NoError(t, <-errCh1)
		assert.ErrorIs(t, <-errCh2, errStopTimeout)
		assert.Equal(t, int32(1), dumpCalls.Load())
		assert.Equal(t, int32(1), revokeCalls.Load())
		assert.Equal(t, int32(1), exitCalls.Load())

		unblockPhase1()
		synctest.Wait()

		// Once the prior dump finishes, a later timeout can start a new dump.
		err := exitWhenStopTimeout(func() error {
			time.Sleep(2 * time.Second)
			return nil
		}, time.Second)
		require.NoError(t, err)
		assert.Equal(t, int32(2), dumpCalls.Load())
	})
}

func TestWaitForStop_PrefersCompletedStop(t *testing.T) {
	future := conc.Go(func() (struct{}, error) { return struct{}{}, nil })
	<-future.Inner()
	dumpDone := make(chan struct{})
	close(dumpDone)

	for range 64 {
		stopped, _ := waitForStop(future, time.Second, dumpDone)
		require.True(t, stopped)
		stopped, _ = waitForStop(future, 0, nil)
		require.True(t, stopped)
	}
}
