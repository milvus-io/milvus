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

//go:build test
// +build test

package packed

/*
#include <stdlib.h>
#include "milvus-storage/ffi_c.h"
*/
import "C"

import (
	"slices"
	"unsafe"
)

type syntheticLobOptions struct {
	corruptLobArray    bool
	nilPathAt          map[int]bool
	nilPropArraysAt    map[int]bool
	injectNilPropEntry map[int]bool
}

func withSyntheticLoonManifest(
	groups []ColumnGroupEntry,
	lobFiles []LobFileInfo,
	opts syntheticLobOptions,
	fn func(*LoadManifest),
) {
	var frees []unsafe.Pointer
	defer func() {
		for _, p := range frees {
			C.free(p)
		}
	}()

	cstr := func(s string) *C.char {
		p := C.CString(s)
		frees = append(frees, unsafe.Pointer(p))
		return p
	}
	alloc := func(n int, elemSize uintptr) unsafe.Pointer {
		p := C.calloc(C.size_t(n), C.size_t(elemSize))
		frees = append(frees, p)
		return p
	}

	var manifest C.LoonManifest
	if len(groups) > 0 {
		cgPtr := alloc(len(groups), unsafe.Sizeof(C.LoonColumnGroup{}))
		cgSlice := unsafe.Slice((*C.LoonColumnGroup)(cgPtr), len(groups))
		for i, g := range groups {
			cgSlice[i].format = cstr(g.Format)
			if len(g.Columns) > 0 {
				colsPtr := alloc(len(g.Columns), unsafe.Sizeof((*C.char)(nil)))
				colSlice := unsafe.Slice((**C.char)(colsPtr), len(g.Columns))
				for j, col := range g.Columns {
					colSlice[j] = cstr(col)
				}
				cgSlice[i].columns = (**C.char)(colsPtr)
				cgSlice[i].num_of_columns = C.uint32_t(len(g.Columns))
			}
			if len(g.Files) > 0 {
				filesPtr := alloc(len(g.Files), unsafe.Sizeof(C.LoonColumnGroupFile{}))
				fileSlice := unsafe.Slice((*C.LoonColumnGroupFile)(filesPtr), len(g.Files))
				for j, f := range g.Files {
					fileSlice[j].path = cstr(f.Path)
					fileSlice[j].start_index = C.int64_t(f.StartIndex)
					fileSlice[j].end_index = C.int64_t(f.EndIndex)
					if len(f.Properties) > 0 {
						keys := make([]string, 0, len(f.Properties))
						for k := range f.Properties {
							keys = append(keys, k)
						}
						slices.Sort(keys)
						keysPtr := alloc(len(keys), unsafe.Sizeof((*C.char)(nil)))
						valsPtr := alloc(len(keys), unsafe.Sizeof((*C.char)(nil)))
						keySlice := unsafe.Slice((**C.char)(keysPtr), len(keys))
						valSlice := unsafe.Slice((**C.char)(valsPtr), len(keys))
						for kIdx, k := range keys {
							keySlice[kIdx] = cstr(k)
							valSlice[kIdx] = cstr(f.Properties[k])
						}
						fileSlice[j].property_keys = (**C.char)(keysPtr)
						fileSlice[j].property_values = (**C.char)(valsPtr)
						fileSlice[j].num_properties = C.uint32_t(len(keys))
					}
				}
				cgSlice[i].files = (*C.LoonColumnGroupFile)(filesPtr)
				cgSlice[i].num_of_files = C.uint32_t(len(g.Files))
			}
		}
		manifest.column_groups.column_group_array = (*C.LoonColumnGroup)(cgPtr)
		manifest.column_groups.num_of_column_groups = C.uint32_t(len(groups))
	}

	if opts.corruptLobArray {
		manifest.lob_files.num_files = 1
		manifest.lob_files.files = nil
	} else if len(lobFiles) > 0 {
		lobsPtr := alloc(len(lobFiles), unsafe.Sizeof(C.LoonLobFileInfo{}))
		lobSlice := unsafe.Slice((*C.LoonLobFileInfo)(lobsPtr), len(lobFiles))
		for i, f := range lobFiles {
			if !opts.nilPathAt[i] {
				lobSlice[i].path = cstr(f.Path)
			}
			lobSlice[i].field_id = C.int64_t(f.FieldID)
			lobSlice[i].total_rows = C.int64_t(f.TotalRows)
			lobSlice[i].valid_rows = C.int64_t(f.ValidRows)
			lobSlice[i].file_size_bytes = C.int64_t(f.FileSizeBytes)
			lobSlice[i].total_bytes = C.int64_t(f.TotalBytes)

			if opts.nilPropArraysAt[i] {
				lobSlice[i].num_properties = 2
				continue
			}

			extraNil := 0
			if opts.injectNilPropEntry[i] {
				extraNil = 1
			}
			totalProps := len(f.Properties) + extraNil
			if totalProps > 0 {
				keys := make([]string, 0, len(f.Properties))
				for k := range f.Properties {
					keys = append(keys, k)
				}
				slices.Sort(keys)
				keysPtr := alloc(totalProps, unsafe.Sizeof((*C.char)(nil)))
				valsPtr := alloc(totalProps, unsafe.Sizeof((*C.char)(nil)))
				keySlice := unsafe.Slice((**C.char)(keysPtr), totalProps)
				valSlice := unsafe.Slice((**C.char)(valsPtr), totalProps)
				for kIdx, k := range keys {
					keySlice[kIdx] = cstr(k)
					valSlice[kIdx] = cstr(f.Properties[k])
				}
				// Extra slot left zero-initialized (nil key & nil value).
				lobSlice[i].property_keys = (**C.char)(keysPtr)
				lobSlice[i].property_values = (**C.char)(valsPtr)
				lobSlice[i].num_properties = C.uint32_t(totalProps)
			}
		}
		manifest.lob_files.files = (*C.LoonLobFileInfo)(lobsPtr)
		manifest.lob_files.num_files = C.uint32_t(len(lobFiles))
	}

	fn(&LoadManifest{native: &manifest})
}
