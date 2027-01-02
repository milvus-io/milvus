//go:build test
// +build test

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

package initcore

/*
#cgo pkg-config: milvus_core

#include <stdlib.h>
#include <stdint.h>
#include <stdbool.h>
#include "common/init_c.h"
#include "segcore/arrow_fs_c.h"
#include "storage/storage_c.h"
*/
import "C"

type storageRuntimeConfig struct {
	cpuThreads                   int
	ioThreads                    int
	s3CRTQueueSizes              uint32
	azureForceFlatNamespace      bool
	parquetReaderBackend         string
	externalParquetReaderBackend string
}

func nativeStorageRuntimeConfig() storageRuntimeConfig {
	cfg := C.GetStorageRuntimeConfig()
	return storageRuntimeConfig{
		cpuThreads:                   int(cfg.cpu_threads),
		ioThreads:                    int(cfg.io_threads),
		s3CRTQueueSizes:              uint32(cfg.s3_crt_queue_sizes),
		azureForceFlatNamespace:      bool(cfg.azure_force_flat_namespace),
		parquetReaderBackend:         C.GoString(cfg.parquet_reader_backend),
		externalParquetReaderBackend: C.GoString(cfg.external_parquet_reader_backend),
	}
}

// CleanArrowFileSystem cleans the filesystem cache
func CleanArrowFileSystem() {
	C.CleanArrowFileSystem()
}
