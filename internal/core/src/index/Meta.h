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

#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

// Index parameter and metadata keys. User-facing index-type names below are
// distinct from persisted registry family names in Families.h; the adapter maps
// between them. Keep vector-only configuration headers out of this shared file.
//
// TODO: move kOverrideRootPathForUT into storage. Production FileManager reads
// this test hook, creating a storage-to-index dependency unrelated to indexing.

namespace milvus::index {
constexpr const char* OPERATOR_TYPE = "operator_type";
constexpr const char* RANGE_VALUE = "range_value";
constexpr const char* LOWER_BOUND_VALUE = "lower_bound_value";
constexpr const char* LOWER_BOUND_INCLUSIVE = "lower_bound_inclusive";
constexpr const char* UPPER_BOUND_VALUE = "upper_bound_value";
constexpr const char* UPPER_BOUND_INCLUSIVE = "upper_bound_inclusive";
constexpr const char* MATCH_VALUE = "match_value";
// below configurations will be persistent, do not edit them.
constexpr const char* MARISA_TRIE_INDEX = "marisa_trie_index";
constexpr const char* MARISA_STR_IDS = "marisa_trie_str_ids";
constexpr const char* MARISA_CSR_INDEX = "marisa_csr_index";
constexpr const char* MARISA_CSR_OFFSETS = "marisa_csr_offsets";

// below meta key of store bitmap indexes
constexpr const char* BITMAP_INDEX_DATA = "bitmap_index_data";
constexpr const char* BITMAP_INDEX_META = "bitmap_index_meta";
constexpr const char* BITMAP_INDEX_LENGTH = "bitmap_index_length";
constexpr const char* BITMAP_INDEX_NUM_ROWS = "bitmap_index_num_rows";
constexpr const char* BITMAP_INDEX_VALID_BITSET = "valid_bitset";

constexpr const char* JSON_PROJECTION_VALIDITY_VERSION =
    "json_projection_validity_version";
constexpr const char* INDEX_TYPE = "index_type";
constexpr const char* METRIC_TYPE = "metric_type";
constexpr const char* EMB_LIST = "embedding_list";
// Vector load parameter: the VECTOR_ARRAY field is element-nullable, so a
// persisted validity bitmap is in the logical element domain.
constexpr const char* ELEMENT_NULLABLE = "element_nullable";
constexpr const char* FILE_NAMES = "file_names";
constexpr const char* HAS_NULL = "has_null";
constexpr const char* INDEX_NULL_OFFSET = "index_null_offset";

// scalar index type
constexpr const char* ASCENDING_SORT = "STL_SORT";
constexpr const char* MARISA_TRIE = "Trie";
constexpr const char* MARISA_TRIE_UPPER = "TRIE";
constexpr const char* INVERTED_INDEX_TYPE = "INVERTED";
constexpr const char* BITMAP_INDEX_TYPE = "BITMAP";
constexpr const char* HYBRID_INDEX_TYPE = "HYBRID";
constexpr const char* RTREE_INDEX_TYPE = "RTREE";
constexpr const char* SCALAR_INDEX_ENGINE_VERSION =
    "scalar_index_engine_version";
constexpr const char* ENABLE_ARRAY_SORT_INDEX = "enable_array_sort_index";
constexpr const char* TANTIVY_INDEX_VERSION = "tantivy_index_version";
constexpr uint32_t TANTIVY_INDEX_LATEST_VERSION = 7;
constexpr uint32_t TANTIVY_INDEX_MINIMUM_VERSION = 5;
constexpr const char* INDEX_NON_ENCODING = "index.nonEncoding";
constexpr const char* NGRAM_INDEX_TYPE = "NGRAM";
constexpr const char* MIN_GRAM = "min_gram";
constexpr const char* MAX_GRAM = "max_gram";
constexpr const char* FMINDEX_INDEX_TYPE = "FMINDEX";
// FM-index build param: suffix-array sampling rate (space vs. locate latency).
constexpr const char* FM_SA_SAMPLE_RATE = "fm_sa_sample_rate";
// FM-index build param: rank-directory block granularity in bytes (power-of-two
// multiple of 8 in [8, 128]); larger shrinks resident directory RAM. Default 64.
constexpr const char* FM_BLOCK_BYTES = "fm_block_bytes";
// Bit-sliced index for INT8, INT16, INT32 and INT64 fields. Selected only by
// this explicit index type.
constexpr const char* BSI_INDEX_TYPE = "BSI";

constexpr const char* JSON_KEY_STATS_INDEX_TYPE = "JsonKeyStats";
// index meta
constexpr const char* COLLECTION_ID = "collection_id";
constexpr const char* PARTITION_ID = "partition_id";
constexpr const char* SEGMENT_ID = "segment_id";
constexpr const char* FIELD_ID = "field_id";
constexpr const char* INDEX_BUILD_ID = "index_build_id";
constexpr const char* INDEX_ID = "index_id";
constexpr const char* INDEX_VERSION = "index_version";
constexpr const char* INDEX_ENGINE_VERSION = "index_engine_version";
constexpr const char* BITMAP_INDEX_CARDINALITY_LIMIT =
    "bitmap_cardinality_limit";
constexpr const char* HYBRID_LOW_CARDINALITY_INDEX_TYPE =
    "hybrid_low_cardinality_index_type";
constexpr const char* HYBRID_HIGH_CARDINALITY_INDEX_TYPE =
    "hybrid_high_cardinality_index_type";

// System-reserved index-param key carrying the PK lookup index type (design
// 20261119). Only DataCoord-set pk_indexed segments carry it; user scalar
// indexes on the PK field never do, so segcore can distinguish the explicit
// pk_indexed fact from a user INVERTED/Trie/STL_SORT index.
constexpr const char* PK_INDEX_TYPE = "pk_index_type";
// Values of PK_INDEX_TYPE. STL_SORT is the in-repo PK lookup implementation;
// OTHER is a future implementation (e.g. a dedicated PK index family).
constexpr const char* PK_INDEX_TYPE_STL_SORT = "STL_SORT";

// index config key
constexpr const char* ENABLE_ASYNC_LOAD = "enable_async_load";
constexpr const char* MMAP_FILE_PATH = "mmap_filepath";
constexpr const char* ENABLE_MMAP = "enable_mmap";
constexpr const char* ENABLE_MMAP_I2O_MAP = "enable_mmap_i2o_map";
constexpr const char* ENABLE_MMAP_O2I_MAP = "enable_mmap_o2i_map";
constexpr const char* WARMUP = "warmup";
constexpr const char* INDEX_FILES = "index_files";
constexpr const char* INDEX_SIZE = "index_size";
constexpr const char* ENABLE_OFFSET_CACHE = "indexoffsetcache.enabled";
constexpr const char* LEGACY_ROW_DOMAIN_KEY = "legacy_row_domain";

// VecIndex file metas
constexpr const char* DISK_ANN_PREFIX_PATH = "index_prefix";
constexpr const char* DISK_ANN_RAW_DATA_PATH = "data_path";
constexpr const char* EMB_LIST_META_PATH = "emb_list_meta_file_path";
constexpr const char* EMB_LIST_META_FILE_NAME = "emb_list_meta";
constexpr const char* EMB_LIST_RAW_INDEX_PATH = "emb_list_raw_index_file_path";
constexpr const char* EMB_LIST_RAW_INDEX_FILE_NAME = "emb_list_raw_index";
constexpr const char* EMB_LIST_OFFSETS_PATH = "emb_list_offset_file_path";
constexpr const char* VALID_DATA_PATH_KEY = "valid_data_file_path";

inline constexpr std::size_t kBitmapFrozenBatchBytes = 16 * 1024 * 1024;

// JSON path index file names
constexpr const char* INDEX_NON_EXIST_OFFSET_FILE_NAME =
    "json_index_non_exist_offsets";
constexpr const char* INDEX_JSON_NULL_VALUE_OFFSET_FILE_NAME =
    "json_index_null_value_offsets";
constexpr const char* INDEX_JSON_EMPTY_CONTAINER_OFFSET_FILE_NAME =
    "json_index_empty_container_offsets";
constexpr const char* JSON_INDEX_HAS_NULL_VALUES = "has_json_null_values";
constexpr const char* JSON_INDEX_HAS_EMPTY_CONTAINERS =
    "has_json_empty_containers";

// VecIndex node filtering
constexpr const char* VEC_OPT_FIELDS_PATH = "opt_fields_path";

// DiskAnn build params
constexpr const char* DISK_ANN_MAX_DEGREE = "max_degree";
constexpr const char* DISK_ANN_SEARCH_LIST_SIZE = "search_list_size";
constexpr const char* DISK_ANN_PQ_CODE_BUDGET = "pq_code_budget_gb";
constexpr const char* DISK_ANN_BUILD_DRAM_BUDGET = "build_dram_budget_gb";
constexpr const char* DISK_ANN_BUILD_THREAD_NUM = "num_build_thread";
constexpr const char* DISK_ANN_PQ_DIMS = "disk_pq_dims";
constexpr const char* DISK_ANN_THREADS_NUM = "num_threads";

// DiskAnn prepare params
constexpr const char* DISK_ANN_LOAD_THREAD_NUM = "num_load_thread";
constexpr const char* DISK_ANN_SEARCH_CACHE_BUDGET = "search_cache_budget_gb";
constexpr const char* DISK_ANN_PREPARE_WARM_UP = "warm_up";
constexpr const char* DISK_ANN_PREPARE_USE_BFS_CACHE = "use_bfs_cache";

// DiskAnn query params
constexpr const char* DISK_ANN_QUERY_LIST = "search_list";
constexpr const char* DISK_ANN_QUERY_BEAMWIDTH = "beamwidth";

// HNSW query params
constexpr const char* HNSW_QUERY_EF = "ef";

}  // namespace milvus::index
