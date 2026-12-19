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

	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

// ResourceGroupType is the model type of QueryCoord resource groups, values
// of *querypb.ResourceGroup stored with proto.Marshal at
// queryCoord-ResourceGroup/{name}, unchanged from the typed catalog
// methods. The value carries its name.
var ResourceGroupType = registerProtoType("queryCoord-ResourceGroup/{}",
	func(v *querypb.ResourceGroup) []string { return []string{v.GetName()} })

// SaveResourceGroup returns an UpdateAction that creates or replaces rg.
func SaveResourceGroup(rg *querypb.ResourceGroup) UpdateAction { return save(rg) }

// DropResourceGroup returns an UpdateAction that removes the resource group
// name.
func DropResourceGroup(name string) UpdateAction {
	return drop(&querypb.ResourceGroup{Name: name})
}

// ListResourceGroups returns every stored resource group.
func ListResourceGroups(ctx context.Context, c GenericCatalog) ([]*querypb.ResourceGroup, error) {
	return ListValues[*querypb.ResourceGroup](ctx, c, ResourceGroupType, nil)
}
