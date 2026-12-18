package components

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime/pprof"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
	"go.uber.org/zap"

	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v2/log"
	"github.com/milvus-io/milvus/pkg/v2/util/conc"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
)

const defaultDumpPprofTimeout = 3 * time.Second

var (
	errStopTimeout   = errors.New("stop timeout")
	dumpPprofTimeout = defaultDumpPprofTimeout
	dumpPprofRunning atomic.Bool
	forceExit        = os.Exit
)

// exitWhenStopTimeout forces an exit only if stop is still pending after diagnostics.
func exitWhenStopTimeout(stop func() error, timeout time.Duration) error {
	future, err := stopWithTimeout(stop, timeout)
	if !errors.Is(err, errStopTimeout) {
		return err
	}

	start := time.Now()
	stopped, dumpCompleted := waitForStop(future, dumpPprofTimeout, startDumpPprofAsync())
	if stopped {
		stopErr := future.Err()
		log.Info("stop finished during timeout diagnostics",
			zap.String("component", paramtable.GetRole()),
			zap.Duration("cost", time.Since(start)),
			zap.Error(stopErr))
		return errors.Wrap(stopErr, "failed to stop component")
	}

	log.Info("stop progress timeout, force exit",
		zap.String("component", paramtable.GetRole()),
		zap.Duration("cost", time.Since(start)),
		zap.Bool("dumpCompleted", dumpCompleted),
		zap.Error(err))
	sessionutil.RevokeLeasesBeforeExit(time.Second)
	log.Cleanup()
	forceExit(1)
	return err
}

func stopWithTimeout(stop func() error, timeout time.Duration) (*conc.Future[struct{}], error) {
	future := conc.Go(func() (struct{}, error) {
		return struct{}{}, stop()
	})
	if stopped, _ := waitForStop(future, timeout, nil); !stopped {
		return future, errStopTimeout
	}
	return future, errors.Wrap(future.Err(), "failed to stop component")
}

func waitForStop(future *conc.Future[struct{}], timeout time.Duration, dumpDone <-chan struct{}) (stopped, dumpCompleted bool) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-future.Inner():
	case <-dumpDone:
		dumpCompleted = true
	case <-timer.C:
	}
	// Recheck without blocking: select may have picked another ready case.
	return isFutureDone(future), dumpCompleted
}

// The completion channel closes before Future.Done is updated in 2.6.
func isFutureDone[T any](future *conc.Future[T]) bool {
	select {
	case <-future.Inner():
		return true
	default:
		return false
	}
}

func startDumpPprofAsync() <-chan struct{} {
	// All components clean and write the same directory. If a dump is already
	// running, wait only for this component's stop or its diagnostic deadline.
	if !dumpPprofRunning.CompareAndSwap(false, true) {
		return nil
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer dumpPprofRunning.Store(false)
		dumpPprof()
	}()
	return done
}

// profileType defines the structure for each type of profile to be collected
type profileType struct {
	name     string               // Name of the profile type
	filename string               // File path for the profile
	dump     func(*os.File) error // Function to dump the profile data
}

// dumpPprof collects various performance profiles
func dumpPprof() {
	// Get pprof directory from configuration
	pprofDir := paramtable.Get().ProfileCfg.PprofPath.GetValue()

	// Clean existing directory if not empty
	if pprofDir != "" {
		if err := os.RemoveAll(pprofDir); err != nil {
			log.Error("failed to clean pprof directory",
				zap.String("path", pprofDir),
				zap.Error(err))
		}
	}

	// Recreate directory with proper permissions
	if err := os.MkdirAll(pprofDir, 0o755); err != nil {
		log.Error("failed to create pprof directory",
			zap.String("path", pprofDir),
			zap.Error(err))
		return
	}

	// Generate base file path with timestamp
	baseFilePath := filepath.Join(
		pprofDir,
		fmt.Sprintf("%s_pprof_%s",
			paramtable.GetRole(),
			time.Now().Format("20060102_150405"),
		),
	)

	// Define all profile types to be collected
	profiles := []profileType{
		{
			name:     "goroutine",
			filename: baseFilePath + "_goroutine.prof",
			dump: func(f *os.File) error {
				return pprof.Lookup("goroutine").WriteTo(f, 0)
			},
		},
		{
			name:     "heap",
			filename: baseFilePath + "_heap.prof",
			dump: func(f *os.File) error {
				return pprof.WriteHeapProfile(f)
			},
		},
		{
			name:     "block",
			filename: baseFilePath + "_block.prof",
			dump: func(f *os.File) error {
				return pprof.Lookup("block").WriteTo(f, 0)
			},
		},
		{
			name:     "mutex",
			filename: baseFilePath + "_mutex.prof",
			dump: func(f *os.File) error {
				return pprof.Lookup("mutex").WriteTo(f, 0)
			},
		},
	}

	// Create all profile files and store file handles
	files := make(map[string]*os.File)
	for _, p := range profiles {
		f, err := os.Create(p.filename)
		if err != nil {
			log.Error("could not create profile file",
				zap.String("profile", p.name),
				zap.Error(err))
			for filename, f := range files {
				f.Close()
				os.Remove(filename)
			}
			return
		}
		files[p.filename] = f
	}
	// Ensure all files are closed when function returns
	defer func() {
		for _, f := range files {
			f.Close()
		}
	}()

	for _, p := range profiles {
		if err := p.dump(files[p.filename]); err != nil {
			log.Error("could not write profile",
				zap.String("profile", p.name),
				zap.Error(err))
		}
	}
}
