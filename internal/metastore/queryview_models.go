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

package metastore

import (
	"context"
	"path"
	"reflect"
	"strconv"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// LoadConfigType is the model type of QueryView collection load configs,
// values of *viewpb.CollectionLoadConfig stored with proto.Marshal at
// coord/load_info/{collectionID}/{version}, unchanged from the typed
// catalog. A record must carry a non-zero version and the identity of its
// key, or it fails closed.
var LoadConfigType = func() *ModelType {
	t := protoModelType("coord/load_info/{}/{}", func(v *viewpb.CollectionLoadConfig) []string {
		return []string{id(v.GetCollectionID()), strconv.FormatUint(v.GetVersion(), 10)}
	})
	decode := t.Unmarshal
	t.Unmarshal = func(coordinate []string, value []byte) (any, error) {
		v, err := decode(coordinate, value)
		if err != nil {
			return nil, err
		}
		if v.(*viewpb.CollectionLoadConfig).GetVersion() == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("collection load info has no version")
		}
		return v, nil
	}
	t.CheckCoordinate = true
	return RegisterModelType(t)
}()

// SaveLoadConfig returns an UpdateAction that creates or replaces info.
func SaveLoadConfig(info *viewpb.CollectionLoadConfig) UpdateAction { return save(info) }

// DropLoadConfig returns an UpdateAction that removes one version of a
// collection's load config.
func DropLoadConfig(collectionID int64, version uint64) UpdateAction {
	return drop(&viewpb.CollectionLoadConfig{CollectionID: collectionID, Version: version})
}

// DropLoadConfigsOfCollection returns an UpdateAction that removes every
// version of a collection's load config.
func DropLoadConfigsOfCollection(collectionID int64) UpdateAction {
	return dropSubtree(LoadConfigType, id(collectionID))
}

// ListLoadConfigs returns every stored load config version.
func ListLoadConfigs(ctx context.Context, c GenericCatalog) ([]*viewpb.CollectionLoadConfig, error) {
	return ListValues[*viewpb.CollectionLoadConfig](ctx, c, LoadConfigType, nil)
}

// CoordQueryViewType is the model type of the QueryViews QueryCoord owns,
// values of *viewpb.QueryViewOfShard stored at
// coord/qv/{collectionID}/{replicaID}/{vchannelIndex}/{streamingVersion}/{compactVersion}/{queryVersion},
// unchanged from the typed catalog. The stored value omits the ready
// segment IDs, runtime state rebuilt from node responses. A record whose
// value names another key fails closed.
var CoordQueryViewType = RegisterModelType(ModelType{
	Layout:          "coord/qv/{}/{}/{}/{}/{}/{}",
	GoType:          reflect.TypeOf((*viewpb.QueryViewOfShard)(nil)),
	Coordinate:      func(v any) []string { return queryViewCoordinate(v.(*viewpb.QueryViewOfShard).GetMeta()) },
	Marshal:         func(v any) ([]byte, error) { return marshalQueryView(v.(*viewpb.QueryViewOfShard)) },
	Unmarshal:       unmarshalQueryView,
	CheckCoordinate: true,
})

// queryViewCoordinate returns the coordinate of a query view:
// {collectionID, replicaID, vchannelIndex, streamingVersion, compactVersion,
// queryVersion}. A view whose meta lacks a version or whose vchannel does not
// parse, or names another collection, gets empty components, which no key
// accepts: writing it fails, and a stored one fails the coordinate check.
func queryViewCoordinate(meta *viewpb.QueryViewMeta) []string {
	version := meta.GetVersion()
	_, collectionID, vchannelIndex, err := funcutil.ParseVChannel(meta.GetVchannel())
	if version.GetDataVersion() == nil || err != nil || collectionID != meta.GetCollectionId() {
		return make([]string, 6)
	}
	dataVersion := version.GetDataVersion()
	return []string{
		id(meta.GetCollectionId()), id(meta.GetReplicaId()), id(int64(vchannelIndex)),
		id(dataVersion.GetStreamingVersion()), id(dataVersion.GetCompactVersion()), id(version.GetQueryVersion()),
	}
}

// marshalQueryView encodes a query view without its ready segment IDs.
func marshalQueryView(view *viewpb.QueryViewOfShard) ([]byte, error) {
	clone := proto.Clone(view).(*viewpb.QueryViewOfShard)
	for _, qn := range clone.GetQueryNode() {
		for _, p := range qn.GetPartitions() {
			p.ReadySegmentIds = nil
		}
	}
	return proto.Marshal(clone)
}

func unmarshalQueryView(_ []string, value []byte) (any, error) {
	view := &viewpb.QueryViewOfShard{}
	if err := proto.Unmarshal(value, view); err != nil {
		return nil, merr.Wrap(err, "unmarshal persisted query view")
	}
	return view, nil
}

// SaveCoordQueryViews returns the actions that persist views: a view in
// state Dropped deletes its record, any other saves it. When several views
// name one record, the last one wins, as the typed catalog applied them.
func SaveCoordQueryViews(views []*viewpb.QueryViewOfShard) []UpdateAction {
	actions := make([]UpdateAction, 0, len(views))
	index := make(map[string]int, len(views))
	for _, view := range views {
		action := save(view)
		if view.GetMeta().GetState() == viewpb.QueryViewState_QueryViewStateDropped {
			action = drop(view)
		}
		key := path.Join(queryViewCoordinate(view.GetMeta())...)
		if i, ok := index[key]; ok {
			actions[i] = action
			continue
		}
		index[key] = len(actions)
		actions = append(actions, action)
	}
	return actions
}

// ListCoordQueryViews returns every QueryView QueryCoord stored.
func ListCoordQueryViews(ctx context.Context, c GenericCatalog) ([]*viewpb.QueryViewOfShard, error) {
	return ListValues[*viewpb.QueryViewOfShard](ctx, c, CoordQueryViewType, nil)
}
