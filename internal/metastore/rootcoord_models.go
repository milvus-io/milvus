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
	"bytes"
	"fmt"
	"reflect"
	"strconv"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// SuffixSnapshotTombstone is the 3-byte value the removed RootCoord
// SuffixSnapshot wrote instead of deleting a key. The Unmarshal of a type
// that may hold one decodes it to a nil value of the type, which the
// RootCoord catalog drops from its lists: the record is deleted.
var SuffixSnapshotTombstone = []byte{0xE2, 0x9B, 0xBC}

func isTombstone(value []byte) bool { return bytes.Equal(value, SuffixSnapshotTombstone) }

// DatabaseType is the model type of databases, values of *model.Database
// stored as a proto DatabaseInfo at root-coord/database/db-info/{dbID},
// unchanged from the typed catalog. A tombstone decodes to nil.
var DatabaseType = RegisterModelType(ModelType{
	Layout: "root-coord/database/db-info/{}",
	GoType: reflect.TypeOf((*model.Database)(nil)),
	Coordinate: func(v any) []string {
		return []string{id(v.(*model.Database).ID)}
	},
	Marshal: func(v any) ([]byte, error) {
		return proto.Marshal(model.MarshalDatabaseModel(v.(*model.Database)))
	},
	Unmarshal: func(_ []string, value []byte) (any, error) {
		if isTombstone(value) {
			return (*model.Database)(nil), nil
		}
		info := &etcdpb.DatabaseInfo{}
		if err := proto.Unmarshal(value, info); err != nil {
			return nil, err
		}
		return model.UnmarshalDatabaseModel(info), nil
	},
})

// CredentialType is the model type of credentials, values of
// *model.Credential stored as JSON CredentialInfo at
// root-coord/credential/users/{username}, unchanged from the typed
// catalog. The value carries neither the username, which is the key, nor
// the cache-only SHA-256 password.
var CredentialType = RegisterModelType(ModelType{
	Layout: "root-coord/credential/users/{}",
	GoType: reflect.TypeOf((*model.Credential)(nil)),
	Coordinate: func(v any) []string {
		return []string{v.(*model.Credential).Username}
	},
	Marshal: func(v any) ([]byte, error) {
		info := model.MarshalCredentialModel(v.(*model.Credential))
		info.Username = ""
		info.Sha256Password = ""
		return json.Marshal(info)
	},
	Unmarshal: func(coordinate []string, value []byte) (any, error) {
		info := &internalpb.CredentialInfo{}
		if err := json.Unmarshal(value, info); err != nil {
			return nil, merr.WrapErrDataIntegrity(err, "unmarshal credential info")
		}
		info.Username = coordinate[0]
		return model.UnmarshalCredentialModel(info), nil
	},
	// the typed list skipped such keys with a warning
	SkipMalformedKeys: true,
})

// PrivilegeGroupType is the model type of privilege groups, values of
// *milvuspb.PrivilegeGroupInfo stored with proto.Marshal at
// root-coord/privilege-group/{groupName}, unchanged from the typed catalog.
// The typed list read only values, so it loaded a group whose name holds
// "/", which RestoreRBAC accepted before it rejected such names: the list
// still reads it.
var PrivilegeGroupType = RegisterModelType(func() ModelType {
	t := protoModelType("root-coord/privilege-group/{}",
		func(v *milvuspb.PrivilegeGroupInfo) []string { return []string{v.GetGroupName()} })
	t.SlashInLastComponent = true
	return t
}())

// FileResourceType is the model type of file resources, values of
// *internalpb.FileResourceInfo stored with proto.Marshal at
// root-coord/file_resource_info/{resourceID}, unchanged from the typed
// catalog.
var FileResourceType = registerProtoType("root-coord/file_resource_info/{}",
	func(v *internalpb.FileResourceInfo) []string { return []string{id(v.GetId())} })

// FileResourceVersion is the version of the file resource set, stored as a
// bare decimal at root-coord/file_resource_version.
type FileResourceVersion struct {
	Version uint64
}

// FileResourceVersionType is the model type of FileResourceVersion, a
// singleton.
var FileResourceVersionType = RegisterModelType(ModelType{
	Layout:     "root-coord/file_resource_version",
	GoType:     reflect.TypeOf((*FileResourceVersion)(nil)),
	Coordinate: func(any) []string { return nil },
	Marshal: func(v any) ([]byte, error) {
		return []byte(fmt.Sprint(v.(*FileResourceVersion).Version)), nil
	},
	Unmarshal: func(_ []string, value []byte) (any, error) {
		version, err := strconv.ParseUint(string(value), 10, 64)
		if err != nil {
			return nil, err
		}
		return &FileResourceVersion{Version: version}, nil
	},
})

// Aliases have three layouts, one Go type each:
//   - AliasType, root-coord/database/aliases/{dbID}/{name}: an alias of a
//     database, *model.Alias;
//   - NonDBAliasType, root-coord/aliases/{name}: an alias stored without a
//     database (util.NonDBID), *NonDBAlias;
//   - Alias210Type, root-coord/collection-alias/{name}: an alias written
//     before 2.1.0, stored as the CollectionInfo it names, *Alias210,
//     read and deleted, never written.
//
// A read sets DbID from the key (NonDBID without one; the CollectionInfo's
// for Alias210) and leaves State unset, as the typed lists did. A
// tombstone decodes to nil.

// NonDBAlias is an alias stored without a database.
type NonDBAlias model.Alias

// Alias210 is an alias written before 2.1.0.
type Alias210 model.Alias

func unmarshalAliasInfo(value []byte, dbID int64) (*model.Alias, error) {
	info := &etcdpb.AliasInfo{}
	if err := proto.Unmarshal(value, info); err != nil {
		return nil, err
	}
	return &model.Alias{
		Name:         info.GetAliasName(),
		CollectionID: info.GetCollectionId(),
		CreatedTime:  info.GetCreatedTime(),
		DbID:         dbID,
	}, nil
}

// AliasType is the model type of the aliases of a database.
var AliasType = RegisterModelType(ModelType{
	Layout: "root-coord/database/aliases/{}/{}",
	GoType: reflect.TypeOf((*model.Alias)(nil)),
	Coordinate: func(v any) []string {
		a := v.(*model.Alias)
		return []string{id(a.DbID), a.Name}
	},
	Marshal: func(v any) ([]byte, error) {
		return proto.Marshal(model.MarshalAliasModel(v.(*model.Alias)))
	},
	Unmarshal: func(coordinate []string, value []byte) (any, error) {
		if isTombstone(value) {
			return (*model.Alias)(nil), nil
		}
		dbID, err := strconv.ParseInt(coordinate[0], 10, 64)
		if err != nil {
			return nil, merr.WrapErrDataIntegrity(err, "invalid alias database id")
		}
		return unmarshalAliasInfo(value, dbID)
	},
})

// NonDBAliasType is the model type of the aliases stored without a
// database.
var NonDBAliasType = RegisterModelType(ModelType{
	Layout: "root-coord/aliases/{}",
	GoType: reflect.TypeOf((*NonDBAlias)(nil)),
	Coordinate: func(v any) []string {
		return []string{v.(*NonDBAlias).Name}
	},
	Marshal: func(v any) ([]byte, error) {
		return proto.Marshal(model.MarshalAliasModel((*model.Alias)(v.(*NonDBAlias))))
	},
	Unmarshal: func(_ []string, value []byte) (any, error) {
		if isTombstone(value) {
			return (*NonDBAlias)(nil), nil
		}
		a, err := unmarshalAliasInfo(value, util.NonDBID)
		if err != nil {
			return nil, err
		}
		return (*NonDBAlias)(a), nil
	},
})

// Alias210Type is the model type of the aliases written before 2.1.0.
var Alias210Type = RegisterModelType(ModelType{
	Layout: "root-coord/collection-alias/{}",
	GoType: reflect.TypeOf((*Alias210)(nil)),
	Coordinate: func(v any) []string {
		return []string{v.(*Alias210).Name}
	},
	Marshal: func(any) ([]byte, error) {
		return nil, merr.WrapErrServiceInternalMsg("aliases of before 2.1.0 are not written")
	},
	Unmarshal: func(_ []string, value []byte) (any, error) {
		if isTombstone(value) {
			return (*Alias210)(nil), nil
		}
		coll := &etcdpb.CollectionInfo{}
		if err := proto.Unmarshal(value, coll); err != nil {
			return nil, err
		}
		return &Alias210{
			Name:         coll.GetSchema().GetName(),
			CollectionID: coll.GetID(),
			DbID:         coll.GetDbId(),
		}, nil
	},
})

// SaveAlias returns the actions that save alias in its layout and remove
// it from the older layouts.
func SaveAlias(alias *model.Alias) []UpdateAction {
	actions := []UpdateAction{drop(&Alias210{Name: alias.Name})}
	if alias.DbID == util.NonDBID {
		return append(actions, save((*NonDBAlias)(alias)))
	}
	return append(actions, drop(&NonDBAlias{Name: alias.Name}), save(alias))
}

// DropAlias returns the actions that remove the alias name of dbID from
// every layout.
func DropAlias(dbID int64, name string) []UpdateAction {
	actions := []UpdateAction{drop(&Alias210{Name: name}), drop(&NonDBAlias{Name: name})}
	if dbID != util.NonDBID {
		actions = append(actions, drop(&model.Alias{DbID: dbID, Name: name}))
	}
	return actions
}

// SaveDatabase returns the action that creates or replaces db.
func SaveDatabase(db *model.Database) UpdateAction { return save(db) }

// DropDatabase returns the action that removes the database dbID.
func DropDatabase(dbID int64) UpdateAction { return drop(&model.Database{ID: dbID}) }

// SaveCredential returns the action that creates or replaces credential.
func SaveCredential(credential *model.Credential) UpdateAction { return save(credential) }

// SavePrivilegeGroup returns the action that creates or replaces group.
func SavePrivilegeGroup(group *milvuspb.PrivilegeGroupInfo) UpdateAction { return save(group) }

// DropPrivilegeGroup returns the action that removes the group name.
func DropPrivilegeGroup(name string) UpdateAction {
	return drop(&milvuspb.PrivilegeGroupInfo{GroupName: name})
}

// SaveFileResource returns the actions that save resource and the file
// resource version.
func SaveFileResource(resource *internalpb.FileResourceInfo, version uint64) []UpdateAction {
	return []UpdateAction{save(resource), save(&FileResourceVersion{Version: version})}
}

// RemoveFileResource returns the actions that remove the resource and save
// the file resource version.
func RemoveFileResource(resourceID int64, version uint64) []UpdateAction {
	return []UpdateAction{
		drop(&internalpb.FileResourceInfo{Id: resourceID}),
		save(&FileResourceVersion{Version: version}),
	}
}
