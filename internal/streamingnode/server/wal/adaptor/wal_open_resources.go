package adaptor

import (
	"sync"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
)

type walOpenResources struct {
	once             sync.Once
	released         bool // Release and Close are called by the writer open goroutine.
	coldReader       *roWALAdaptorImpl
	cursor           *replica.RecoveryCursor
	roWAL            *roWALAdaptorImpl
	param            *interceptors.InterceptorBuildParam
	queryManager     *vchannel.PChannelRecoveryManager
	queryViewHandler *snview.SNQueryViewHandler
}

func (r *walOpenResources) Close() {
	if r.released {
		return
	}
	r.once.Do(func() {
		// Stop live query event application before synchronous handoff
		// releases run, while keeping the recovery scheduler alive.
		r.queryManager.StopQueryResources()
		// Release callbacks require the recovery scheduler to remain running.
		if r.queryViewHandler != nil {
			r.queryViewHandler.CloseForHandoff()
		}
		if r.param != nil {
			r.param.Clear()
		}
		if r.cursor != nil {
			r.cursor.Close()
		}
		if r.coldReader != nil {
			r.coldReader.Close()
		}
		if r.roWAL != nil {
			r.roWAL.Close()
		}
	})
}

func (r *walOpenResources) Release() {
	r.released = true
}
