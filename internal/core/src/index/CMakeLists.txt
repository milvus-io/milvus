# Copyright (C) 2019-2020 Zilliz. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software distributed under the License
# is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
# or implied. See the License for the specific language governing permissions and limitations under the License

add_source_at_current_directory_recursively()
# Test helpers have ordinary .cpp names but belong only to index_tests.
list(FILTER SOURCE_FILES EXCLUDE REGEX "^test_utils/")

# Match Knowhere's layout for the inline reservation release used by empty
# embedding lists, without changing unrelated consumers' header definitions.
# Its source-specific definitions and target features differ from the target's
# PCH, so compile this translation unit without the shared precompiled header.
set_source_files_properties(vector/VectorMemBuilder.cpp
    PROPERTIES COMPILE_DEFINITIONS NOT_COMPILE_FOR_SWIG
               SKIP_PRECOMPILE_HEADERS ON)
if (CMAKE_SYSTEM_PROCESSOR STREQUAL "x86_64")
    set_property(SOURCE vector/VectorMemBuilder.cpp APPEND
        PROPERTY COMPILE_OPTIONS -msse4.2)
endif()

# These files intentionally define matching translation-unit-local helpers
# (e.g. kEmptyEmbListOffsets). Keep them separate when the target uses unity
# builds. NOTE: milvus_index is not in src/CMakeLists.txt's unity target list
# today (the per-family layout collides far beyond these four files -- see the
# comment there), so these properties are currently inert; they stay as the
# already-known subset for whenever the target is re-enabled.
set_source_files_properties(
    vector/VectorDiskBuilder.cpp
    vector/VectorDiskLoader.cpp
    vector/VectorMemArtifact.cpp
    vector/VectorMemLoader.cpp
    PROPERTIES SKIP_UNITY_BUILD_INCLUSION ON)

if (BUILD_UNIT_TEST)
    # Source-specific COMPILE_DEFINITIONS differ from the shared PCH, so skip
    # PCH on BitmapIndexLoader.cpp under -Werror=invalid-pch.
    set_property(SOURCE scalar/bitmap/BitmapIndexLoader.cpp APPEND
        PROPERTY COMPILE_DEFINITIONS MILVUS_BITMAP_TEST_HOOKS)
    set_source_files_properties(scalar/bitmap/BitmapIndexLoader.cpp
        PROPERTIES SKIP_PRECOMPILE_HEADERS ON)
endif()

# Per-family unity groups for UNITY_BUILD_MODE GROUP (keeps *Loader.cpp solo
# to avoid TU-local helper collisions and critical-path stalls).
set_source_files_properties(
    scalar/bitmap/BitmapIndexArtifact.cpp
    scalar/bitmap/BitmapIndexBuilder.cpp
    scalar/bitmap/BitmapIndexReader.cpp
    PROPERTIES UNITY_GROUP "idx_bitmap")
set_source_files_properties(
    scalar/bsi/BitSlicedIndexBuilder.cpp
    scalar/bsi/BitSlicedIndexReader.cpp
    PROPERTIES UNITY_GROUP "idx_bsi")
set_source_files_properties(
    scalar/fmindex/FmIndexArtifact.cpp
    scalar/fmindex/FmIndexBuilder.cpp
    scalar/fmindex/FmIndexReader.cpp
    PROPERTIES UNITY_GROUP "idx_fmindex")
set_source_files_properties(
    scalar/hybrid/HybridIndexArtifact.cpp
    scalar/hybrid/HybridIndexBuilder.cpp
    PROPERTIES UNITY_GROUP "idx_hybrid")
set_source_files_properties(
    scalar/inverted/InvertedIndexArtifact.cpp
    scalar/inverted/InvertedIndexBuilder.cpp
    scalar/inverted/InvertedIndexReader.cpp
    PROPERTIES UNITY_GROUP "idx_inverted")
set_source_files_properties(
    scalar/json/JsonPathIndexReader.cpp
    scalar/json/JsonProjectedIndexArtifact.cpp
    scalar/json/JsonValueProjection.cpp
    PROPERTIES UNITY_GROUP "idx_json")
set_source_files_properties(
    scalar/marisa/MarisaIndexArtifact.cpp
    scalar/marisa/MarisaIndexBuilder.cpp
    scalar/marisa/MarisaIndexReader.cpp
    PROPERTIES UNITY_GROUP "idx_marisa")
set_source_files_properties(
    scalar/ngram/NgramIndexArtifact.cpp
    scalar/ngram/NgramIndexBuilder.cpp
    scalar/ngram/NgramIndexReader.cpp
    scalar/ngram/NgramRegex.cpp
    PROPERTIES UNITY_GROUP "idx_ngram")
set_source_files_properties(
    scalar/sort/SortedIndexArtifact.cpp
    scalar/sort/SortedIndexBuilder.cpp
    scalar/sort/SortedIndexReader.cpp
    PROPERTIES UNITY_GROUP "idx_sort")
set_source_files_properties(
    scalar/spatial/RTreeEngine.cpp
    scalar/spatial/RTreeIndexArtifact.cpp
    scalar/spatial/RTreeIndexBuilder.cpp
    scalar/spatial/RTreeIndexReader.cpp
    PROPERTIES UNITY_GROUP "idx_spatial")
set_source_files_properties(
    scalar/text/TextIndexArtifact.cpp
    scalar/text/TextIndexBuilder.cpp
    scalar/text/TextIndexReader.cpp
    PROPERTIES UNITY_GROUP "idx_text")

add_library(milvus_index OBJECT ${SOURCE_FILES})
# libsais (PUBLIC) propagates its include dir so the vendored FM-index sources
# under fmindex/ can #include "libsais.h"; milvus_core links the objects (below).
target_link_libraries(milvus_index PUBLIC milvus_conan_deps libsais)
