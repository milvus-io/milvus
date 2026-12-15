package qnview

import (
	"sync"
	"weak"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// PreparedTransformEntry shares parsed deletes across live and replay consumers.
// Callers must treat all returned keys and slices as read-only.
type PreparedTransformEntry struct {
	timeTick     uint64
	deleteBlocks []*PreparedTransformDeleteBlock
}

// NewPreparedTransformEntry detaches the buffered data from the wire message.
// Keep errors on individual blocks so only matching partitions observe them.
func NewPreparedTransformEntry(entry *streamingpb.TransformLogEntry) *PreparedTransformEntry {
	if entry == nil {
		return nil
	}
	blocks := entry.GetDelete().GetBlocks()
	prepared := &PreparedTransformEntry{
		timeTick:     entry.GetTimeTick(),
		deleteBlocks: make([]*PreparedTransformDeleteBlock, len(blocks)),
	}
	for i, block := range blocks {
		pks, err := parseTransformDeletePrimaryKeys(block.GetPrimaryKeys())
		prepared.deleteBlocks[i] = &PreparedTransformDeleteBlock{
			partitionID: block.GetPartitionId(),
			timeTick:    prepared.timeTick,
			pks:         pks,
			parseErr:    err,
		}
	}
	return prepared
}

func (e *PreparedTransformEntry) TimeTick() uint64 {
	if e == nil {
		return 0
	}
	return e.timeTick
}

func (e *PreparedTransformEntry) DeleteBlocks() []*PreparedTransformDeleteBlock {
	if e == nil {
		return nil
	}
	return e.deleteBlocks
}

// PreparedTransformDeleteBlock retains parsed keys for replay. Its weak cache
// lets concurrent consumers share hashes without pinning them for the full retention window.
type PreparedTransformDeleteBlock struct {
	partitionID int64
	timeTick    uint64
	pks         storage.PrimaryKeys
	parseErr    error

	cacheMu sync.Mutex
	cache   weak.Pointer[storage.BatchLocationsCache]
}

func (b *PreparedTransformDeleteBlock) PartitionID() int64 {
	if b == nil {
		return 0
	}
	return b.partitionID
}

func (b *PreparedTransformDeleteBlock) TimeTick() uint64 {
	if b == nil {
		return 0
	}
	return b.timeTick
}

func (b *PreparedTransformDeleteBlock) PrimaryKeys() (storage.PrimaryKeys, error) {
	if b == nil {
		return nil, nil
	}
	return b.pks, b.parseErr
}

func (b *PreparedTransformDeleteBlock) LocationsCache() (*storage.BatchLocationsCache, error) {
	pks, err := b.PrimaryKeys()
	if err != nil || pks == nil || pks.Len() == 0 {
		return nil, err
	}
	b.cacheMu.Lock()
	defer b.cacheMu.Unlock()
	if lc := b.cache.Value(); lc != nil {
		return lc, nil
	}
	lc := storage.NewBatchLocationsCacheFromPrimaryKeys(pks)
	b.cache = weak.Make(lc)
	return lc, nil
}

func parseTransformDeletePrimaryKeys(ids *schemapb.IDs) (pks storage.PrimaryKeys, err error) {
	if ids == nil || ids.IdField == nil {
		return nil, merr.WrapErrServiceInternalMsg("transform delete primary keys are empty")
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			pks = nil
			if cause, ok := recovered.(error); ok {
				err = merr.Wrap(cause, "failed to parse transform delete primary keys")
			} else {
				err = merr.WrapErrServiceInternalMsg("failed to parse transform delete primary keys: %v", recovered)
			}
		}
	}()
	pks = storage.ParseIDs2PrimaryKeysBatch(ids)
	if pks == nil {
		return nil, merr.WrapErrServiceInternalMsg("failed to parse transform delete primary keys")
	}
	return pks, nil
}
