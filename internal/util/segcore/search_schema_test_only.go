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

//go:build test && dynamic

package segcore

/*
#include <stdlib.h>
#include "common/arrow_c_data_c.h"
*/
import "C"

import (
	"unsafe"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/cdata"
)

// Arrow Go exports even empty metadata as a non-null buffer. Mirror the
// Arrow C++ exporter, which uses null when a field has no metadata.
func exportSearchSchemaForTest(schema *arrow.Schema, dest *cdata.CArrowSchema) {
	cdata.ExportArrowSchema(schema, dest)
	root := (*C.struct_ArrowSchema)(unsafe.Pointer(dest))
	if schema.Metadata().Len() == 0 {
		C.free(unsafe.Pointer(root.metadata))
		root.metadata = nil
	}
	for i, child := range unsafe.Slice(root.children, int(root.n_children)) {
		if schema.Field(i).Metadata.Len() == 0 {
			C.free(unsafe.Pointer(child.metadata))
			child.metadata = nil
		}
	}
}
