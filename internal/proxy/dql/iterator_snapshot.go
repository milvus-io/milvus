package dql

import (
	"encoding/base64"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const iteratorSnapshotPrefix = "c2:"

// Strip the Proxy-only envelope without changing the SDK request. The usual
// V2 parser still validates the inner c1 position and prepares the worker plan.
func iteratorPageParams(params []*commonpb.KeyValuePair, collectionID int64, barrier uint64) ([]*commonpb.KeyValuePair, *viewpb.SearchIteratorSnapshot, error) {
	var snapshot *viewpb.SearchIteratorSnapshot
	seen := false
	for i, param := range params {
		if param.GetKey() != SearchIterCursorKey {
			continue
		}
		if seen {
			return nil, nil, merr.WrapErrParameterInvalidMsg("duplicate search iterator cursor")
		}
		seen = true
		payload, ok := strings.CutPrefix(param.GetValue(), iteratorSnapshotPrefix)
		if !ok {
			continue
		}
		raw, err := base64.RawStdEncoding.DecodeString(payload)
		snapshot = &viewpb.SearchIteratorSnapshot{}
		if err != nil || proto.Unmarshal(raw, snapshot) != nil ||
			!strings.HasPrefix(snapshot.Position, searchIteratorCursorVersion+":") || len(snapshot.Views) == 0 ||
			snapshot.CollectionId != collectionID || barrier == 0 || snapshot.BarrierMvcc != barrier {
			return nil, nil, merr.WrapErrParameterInvalidMsg("invalid search iterator snapshot or timestamp")
		}
		params = slices.Clone(params)
		params[i] = &commonpb.KeyValuePair{Key: SearchIterCursorKey, Value: snapshot.Position}
	}
	return params, snapshot, nil
}

// Use the successful plans, including any replacement before the first Chunk.
// A c2 continuation must never fall back to an unpinned c1 cursor.
func (t *SearchTask) iteratorPageCursor(position string) (string, error) {
	if t.iteratorSnapshot == nil {
		return position, nil
	}
	if len(t.queryViewPlans) == 0 || (t.iteratorSnapshot.Position != "" && len(t.queryViewPlans) != len(t.iteratorSnapshot.Views)) {
		return "", merr.Wrap(merr.ErrSnapshotNotFound, "missing search iterator plans")
	}
	snapshot := &viewpb.SearchIteratorSnapshot{
		Position: position, CollectionId: t.GetCollectionID(), BarrierMvcc: t.MvccTimestamp,
		Views: make(map[string]*viewpb.SearchIteratorView, len(t.queryViewPlans)),
	}
	for _, plan := range t.queryViewPlans {
		channel := plan.ShardID.VChannel
		if channel == "" || plan.ShardID.ReplicaID == 0 || plan.IteratorLeaseID == "" || plan.Version == nil || snapshot.Views[channel] != nil {
			return "", merr.Wrap(merr.ErrSnapshotNotFound, "incomplete search iterator plans")
		}
		snapshot.Views[channel] = &viewpb.SearchIteratorView{
			ReplicaId: plan.ShardID.ReplicaID, Version: plan.Version, LeaseId: plan.IteratorLeaseID,
		}
	}
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(snapshot)
	if err != nil {
		return "", merr.Wrap(err, "encode search iterator cursor")
	}
	return iteratorSnapshotPrefix + base64.RawStdEncoding.EncodeToString(raw), nil
}
