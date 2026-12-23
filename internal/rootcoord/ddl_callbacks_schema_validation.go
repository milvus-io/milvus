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

package rootcoord

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/materializedview"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func validateSchemaEvolution(oldColl *model.Collection, newSchema *schemapb.CollectionSchema) error {
	var oldSchema *schemapb.CollectionSchema
	if oldColl != nil {
		oldSchema = oldColl.ToCollectionSchemaPB()
	}
	return schemautil.ValidateSchemaEvolution(oldSchema, newSchema)
}

func (c *Core) validateMaterializedSchemaEvolution(coll *model.Collection, schema *schemapb.CollectionSchema) error {
	if err := validateSchemaEvolution(coll, schema); err != nil {
		return err
	}
	return c.validateMaterializedDependencies(coll, schema)
}

func (c *Core) validateMaterializedDependencies(coll *model.Collection, schema *schemapb.CollectionSchema) error {
	if coll.MaterializedView != nil {
		return merr.WrapErrParameterInvalidMsg("a materialized view cannot be altered")
	}
	for _, dependent := range c.meta.ListMaterializedViewsBySource(coll.CollectionID, false) {
		info := dependent.MaterializedView
		for original, id := range info.Meta.SourceBinding.SourceFieldIds {
			old := typeutil.GetField(coll.SchemaView(), id)
			next := typeutil.GetField(schema, id)
			target := typeutil.GetFieldByName(info.Schema, original)
			if old == nil || next == nil || old.DataType != next.DataType || old.ElementType != next.ElementType || (target != nil && !materializedview.AcceptsSourceField(target, next)) {
				return merr.WrapErrParameterInvalidMsg("materialized view %s depends on source field %s", dependent.Name, original)
			}
		}
	}
	return nil
}
