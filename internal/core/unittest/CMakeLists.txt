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

include_directories(${CMAKE_HOME_DIRECTORY}/src)
include_directories(${CMAKE_HOME_DIRECTORY}/src/thirdparty)
include_directories(${CMAKE_CURRENT_SOURCE_DIR})
if(USE_TSAN)
    add_subdirectory(tsan)
endif()
include_directories(
    ${KNOWHERE_INCLUDE_DIR}
    ${SIMDJSON_INCLUDE_DIR}
    ${TANTIVY_INCLUDE_DIR}
    ${MILVUS_STORAGE_INCLUDE_DIR}
)

# Plan parser shared library
set(PLANPARSER_INCLUDE_DIR ${CMAKE_HOME_DIRECTORY}/output/include)
set(PLANPARSER_LIB_DIR ${CMAKE_HOME_DIRECTORY}/output/lib)
# Prefer the source-built milvus-common headers over any leftovers from an
# earlier installation.
include_directories(BEFORE SYSTEM ${MILVUS_COMMON_INCLUDE_DIR})
include_directories(${PLANPARSER_INCLUDE_DIR})
link_directories(${PLANPARSER_LIB_DIR})

add_definitions(-DMILVUS_TEST_SEGCORE_YAML_PATH="${CMAKE_CURRENT_SOURCE_DIR}/test_utils/test_segcore.yaml")

# Collect test files from source directories using glob pattern
file(GLOB_RECURSE SOURCE_TEST_FILES
    "${CMAKE_HOME_DIRECTORY}/src/**/*Test.cpp"
    "${CMAKE_HOME_DIRECTORY}/src/**/*_test.cpp"
)

# TODO: better to use ls/find pattern
set(MILVUS_TEST_FILES
        ${SOURCE_TEST_FILES}
        ${CMAKE_HOME_DIRECTORY}/src/index/test_utils/TestArtifactIO.cpp
        init_gtest.cpp
        test_bloom_filter_expr.cpp
        test_roaring_filter_expr.cpp
        test_loading.cpp
        test_exec.cpp
        test_timestamptz_arith_compare.cpp
        test_timestamptz_compare.cpp
        test_offsets_eval_correctness.cpp
        test_expr_materialized_view.cpp
        test_float16.cpp
        test_search_group_by.cpp
        test_iterative_filter.cpp
        test_integer_overflow.cpp
        test_query.cpp
        test_scorer.cpp
        test_sealed.cpp
        test_storage.cpp
        test_s3_endpoint_auth.cpp
        test_plugin_loader.cpp
        test_string_expr.cpp
        test_rust_result.cpp
        test_storage_v2_index_raw_data.cpp
        test_group_by_json.cpp
        test_element_filter.cpp
        test_query_group_by.cpp
        test_minhash.cpp
        test_boost_score_c.cpp
        test_sort_buffer.cpp
        test_row_container.cpp
        test_query_order_by.cpp
        test_determine_use_index.cpp
        test_virtual_pk.cpp
        test_mvcc_fast_path.cpp
        test_external_take.cpp
        test_arrow_canonicalize.cpp
        TextLobSpilloverTest.cpp
        test_commit_timestamp.cpp
        test_schema_reopen.cpp
        test_growing_concurrent_reopen.cpp
        test_segment_read_lease.cpp
        CipherPluginContextTest.cpp
        test_knowhere_status_mapping.cpp
        test_storage_error_code.cpp
        test_loon_ffi_error_passthrough.cpp
        test_cabi_exception_containment.cpp
        )

set(INDEX_TEST_FILES
        ${CMAKE_HOME_DIRECTORY}/src/grep/SegmentGrepTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/IndexLoadContextTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/segcore/json_stats/BsonInvertedIndexTranslatorTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/segcore/indexing/FieldIndexCapabilityTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/segcore/indexing/SealedIndexLoaderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/segcore/indexing/TextMatchIndexLoaderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/LegacyIndexLoadTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/indexbuilder/BuildInputMaterializerTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/indexbuilder/MaterializerArrayTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/LoadResourceTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/PackedIndexLoadTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/contracts/RegistryTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/contracts/build/ArtifactBuilderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/contracts/growing/GrowingIndexTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/contracts/query/IndexReaderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/contracts/query/JsonIndexReaderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/contracts/query/NgramReaderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/contracts/query/NullReaderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/contracts/query/PatternMatchReaderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/contracts/query/ScalarPredicateReaderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/contracts/query/ScalarValueReaderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/contracts/query/SpatialReaderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/contracts/query/TextMatchReaderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/contracts/query/VectorReaderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/bitmap/BitmapIndexArtifactTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/bitmap/BitmapIndexReaderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/bsi/BitSlicedIndexArtifactTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/bsi/BitSlicedIndexFamilyTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/bsi/BitSlicedIndexInt32Test.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/bsi/BitSlicedIndexReaderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/bsi/BitSlicedIndexWidthsTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/fmindex/FmIndexArtifactTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/fmindex/FmIndexBuilderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/fmindex/FmIndexLibraryTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/fmindex/FmIndexReaderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/hybrid/HybridIndexBuilderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/inverted/InvertedIndexArtifactTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/inverted/InvertedIndexReaderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/json/JsonProjectedHybridIndexBuilderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/marisa/MarisaIndexArtifactTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/marisa/MarisaIndexReaderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/ngram/NgramIndexReaderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/ngram/NgramGrepTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/sort/SortedIndexArtifactTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/sort/SortedIndexReaderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/sort/SortedMembershipTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/spatial/RTreeIndexArtifactTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/spatial/RTreeIndexReaderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/text/TextIndexArtifactTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/test_utils/CaseTestDriverTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/test_utils/IndexUtilsTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/vector/VectorDiskFamilyTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/vector/VectorFamilyTest.cpp
        )
set(INDEX_TEST_SUPPORT_FILES
        ${CMAKE_HOME_DIRECTORY}/src/index/test_utils/JsonDataSets.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/test_utils/ScalarReaderBackends.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/test_utils/ScalarReaderFactory.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/test_utils/ScalarDataSets.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/test_utils/TestArtifactIO.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/test_utils/TextAndCandidateDataSets.cpp
        )
list(REMOVE_ITEM MILVUS_TEST_FILES ${INDEX_TEST_FILES})

# This acceptance target exercises only the current index contracts. Keep it
# out of all_tests so deleted legacy index APIs cannot prevent it from being
# compiled and run independently.
list(FILTER MILVUS_TEST_FILES EXCLUDE REGEX "index_runtime_acceptance_test\\.cpp$")

if ( NOT (INDEX_ENGINE STREQUAL "cardinal") )
    list(FILTER MILVUS_TEST_FILES EXCLUDE REGEX "KmeansClusteringTest\\.cpp$")
endif()

# bitset has its own test binary
list(FILTER MILVUS_TEST_FILES EXCLUDE REGEX "BitsetTest\\.cpp$")

if (NOT (LINUX OR APPLE))
    list(FILTER MILVUS_TEST_FILES EXCLUDE REGEX "(BuildSession.*|GISIndexRefinement)Test\\.cpp$")
    list(FILTER MILVUS_TEST_FILES EXCLUDE REGEX "ArrayTest\\.cpp$")
    list(FILTER MILVUS_TEST_FILES EXCLUDE REGEX "ExprArrayTest\\.cpp$")
endif()

# Remote FS tests opt in with MILVUS_TEST_REMOTE_FS (MinIO) or
# MILVUS_TEST_AZURE_FS (Azurite). Explicit opt-in must fail on backend errors.

add_compile_definitions(
        MILVUS_CPPUT_OUTPUT_DIR="${CMAKE_INSTALL_PREFIX}/cpput_output"
        MILVUS_UNIT_TEST)

if (LINUX)
    # milvus-storage's Rust bridge (librust_bridge.a) statically embeds xxhash
    # and re-exports its XXH* symbols globally. These collide with the conan
    # xxhash that milvus_core links for BloomFilter/MinHash, so linking the
    # unit-test binaries fails with "multiple definition of `XXH...'". Tell the
    # GNU linker to keep the first definition instead of erroring on the
    # duplicate. Applies to every test target declared below (and subdirs).
    add_link_options("LINKER:--allow-multiple-definition")
endif()

add_executable(storage_trace_test EXCLUDE_FROM_ALL
        ${CMAKE_HOME_DIRECTORY}/src/common/StorageTrace.cpp
        ${CMAKE_HOME_DIRECTORY}/src/common/StorageTraceTest.cpp)
target_link_libraries(storage_trace_test PRIVATE
        GTest::gtest_main milvus_conan_deps milvus-storage)

add_library(milvus_test_shared_utils OBJECT
        test_utils/cachinglayer_test_utils.cpp
        test_utils/GenExprProto.cpp
        )

target_link_libraries(milvus_test_shared_utils PRIVATE
        milvus_core
        milvus_conan_deps
        knowhere
        milvus-storage
        )

add_library(milvus_test_utils OBJECT
        test_utils/DataGen.cpp
        test_utils/storage_test_utils.cpp
        )

target_link_libraries(milvus_test_utils PRIVATE
        GTest::gtest
        milvus_core
        milvus_conan_deps
        knowhere
        milvus-storage
        )

add_executable(all_tests
        ${MILVUS_TEST_FILES}
        $<TARGET_OBJECTS:milvus_test_utils>
        $<TARGET_OBJECTS:milvus_test_shared_utils>
        )

target_link_libraries(all_tests
        GTest::gtest
        GTest::gmock
        milvus_core
        milvus_conan_deps
        knowhere
        milvus-storage
        AWS::aws-crt-cpp
        )

# Link plan parser library using full path and set RPATH
target_link_options(all_tests PRIVATE "-L${PLANPARSER_LIB_DIR}")
target_link_libraries(all_tests milvus-planparser-cpp)
# Load this build's core before any stale installed copy in output/lib.
set_target_properties(all_tests PROPERTIES
        BUILD_RPATH "$<TARGET_FILE_DIR:milvus_core>;${PLANPARSER_LIB_DIR}"
        INSTALL_RPATH "${PLANPARSER_LIB_DIR}"
        )

milvus_check_aws_runtime(all_tests)

if (LINUX)
    add_test(NAME aws_runtime_link_check
        COMMAND ${CMAKE_COMMAND}
            -DCHECK_SCRIPT=${MILVUS_SOURCE_DIR}/cmake/CheckAwsRuntime.cmake
            -DCXX=${CMAKE_CXX_COMPILER}
            -DNM=${CMAKE_NM}
            -DSTRIP=${CMAKE_STRIP}
            -DWORK_DIR=${CMAKE_CURRENT_BINARY_DIR}/aws-runtime-link-check
            -P ${CMAKE_CURRENT_SOURCE_DIR}/check_aws_runtime_test.cmake)
endif()

install(TARGETS all_tests DESTINATION unittest)

add_executable(index_tests
        init_gtest.cpp
        ${INDEX_TEST_FILES}
        ${INDEX_TEST_SUPPORT_FILES}
        $<TARGET_OBJECTS:milvus_test_shared_utils>
        )

# The serialization test constructs an IndexNode subclass in Milvus.
set_source_files_properties(
        ${CMAKE_HOME_DIRECTORY}/src/index/vector/VectorDiskFamilyTest.cpp
        PROPERTIES COMPILE_DEFINITIONS NOT_COMPILE_FOR_SWIG
                   SKIP_PRECOMPILE_HEADERS ON
                   SKIP_UNITY_BUILD_INCLUSION ON)
if (CMAKE_SYSTEM_PROCESSOR STREQUAL "x86_64")
    set_property(SOURCE
            ${CMAKE_HOME_DIRECTORY}/src/index/vector/VectorDiskFamilyTest.cpp
            APPEND PROPERTY COMPILE_OPTIONS -msse4.2)
endif()

# milvus_core's legacy public link interface repeats static dependencies that
# are already linked into its runtime image. Link that image directly so this
# focused executable does not construct and destroy duplicate global objects;
# list shared libraries referenced directly by test objects without importing
# their transitive static interfaces.
string(TOUPPER "${CMAKE_BUILD_TYPE}" INDEX_TEST_BUILD_TYPE)
set(INDEX_TEST_FOLLY_DIRS
        "${folly_Folly_folly_LIB_DIRS_${INDEX_TEST_BUILD_TYPE}}")
find_library(INDEX_TEST_FOLLY_LIBRARY
        NAMES folly
        PATHS ${INDEX_TEST_FOLLY_DIRS}
        NO_DEFAULT_PATH
        NO_CACHE
        REQUIRED)
set(INDEX_TEST_FMT_DIRS "${fmt_fmt_fmt_LIB_DIRS_${INDEX_TEST_BUILD_TYPE}}")
find_library(INDEX_TEST_FMT_LIBRARY
        NAMES fmt
        PATHS ${INDEX_TEST_FMT_DIRS}
        NO_DEFAULT_PATH
        NO_CACHE
        REQUIRED)
target_link_libraries(
        index_tests
        PRIVATE
        GTest::gtest
        GEOS::geos_c
        "$<COMPILE_ONLY:milvus_core>"
        "$<TARGET_FILE:milvus_core>"
        "$<TARGET_FILE:milvus-storage>"
        "$<TARGET_FILE:knowhere>"
        "$<TARGET_FILE:milvus-common>"
        gRPC::grpc++
        Boost::filesystem
        glog::glog
        "${INDEX_TEST_FOLLY_LIBRARY}"
        "${INDEX_TEST_FMT_LIBRARY}")
add_dependencies(index_tests milvus_core)
add_test(NAME index_tests COMMAND index_tests)
install(TARGETS index_tests DESTINATION unittest)

add_executable(index_runtime_acceptance_test
        init_gtest.cpp
        index_runtime_acceptance_test.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/test_utils/TestArtifactIO.cpp
        )

# Use the same shared-runtime boundary as index_tests to avoid duplicate
# global objects from milvus_core's transitive static dependencies.
target_link_libraries(index_runtime_acceptance_test
        PRIVATE
        GTest::gtest
        "$<COMPILE_ONLY:milvus_core>"
        "$<TARGET_FILE:milvus_core>"
        "$<TARGET_FILE:milvus-storage>"
        "$<TARGET_FILE:knowhere>"
        "$<TARGET_FILE:milvus-common>"
        gRPC::grpc++
        Boost::filesystem
        glog::glog
        "${INDEX_TEST_FOLLY_LIBRARY}"
        "${INDEX_TEST_FMT_LIBRARY}")
add_dependencies(index_runtime_acceptance_test milvus_core)

install(TARGETS index_runtime_acceptance_test DESTINATION unittest)

add_subdirectory(test_json_stats)

# bitset unit test
include(CheckCXXCompilerFlag)
include(CheckIncludeFileCXX)

check_cxx_compiler_flag("-march=armv8-a+sve" COMPILER_SUPPORTS_SVE)
check_include_file_cxx("arm_sve.h" COMPILER_HAS_ARM_SVE_HEADER)

add_executable(bitset_test
        ${CMAKE_HOME_DIRECTORY}/src/bitset/BitsetTest.cpp
)

if (COMPILER_SUPPORTS_SVE AND COMPILER_HAS_ARM_SVE_HEADER)
        message(STATUS "SVE support for the bitset library UT is enabled")
        target_compile_definitions(bitset_test PRIVATE BITSET_ENABLE_SVE_SUPPORT=1)

        set_source_files_properties(${CMAKE_HOME_DIRECTORY}/src/bitset/BitsetTest.cpp PROPERTIES COMPILE_FLAGS "-march=armv8-a+sve")
else()
        message(STATUS "SVE support for the bitset library UT is disabled")
endif()

target_link_libraries(bitset_test
        milvus_bitset
        GTest::gtest
)
if (LINUX)
    # folly shared library requires libaio; use --no-as-needed to ensure
    # the linker pulls it in even when bitset_test doesn't reference aio directly
    target_link_options(bitset_test PRIVATE "LINKER:--no-as-needed")
    target_link_libraries(bitset_test aio)
endif()
install(TARGETS bitset_test DESTINATION unittest)

add_executable(test_json_uint64 ${CMAKE_HOME_DIRECTORY}/src/exec/expression/ExprJsonUint64Test.cpp)
target_link_libraries(test_json_uint64 GTest::gtest GTest::gtest_main milvus_core milvus_conan_deps knowhere milvus-storage)
target_link_options(test_json_uint64 PRIVATE "-L${PLANPARSER_LIB_DIR}")
target_link_libraries(test_json_uint64 milvus-planparser-cpp)
set_target_properties(test_json_uint64 PROPERTIES BUILD_RPATH "${PLANPARSER_LIB_DIR}" INSTALL_RPATH "${PLANPARSER_LIB_DIR}")
install(TARGETS test_json_uint64 DESTINATION unittest)

# ---- Unit Test Compile Acceleration (Shared PCH + Unity Build) ----
set(MILVUS_UT_ACCEL_TARGETS
    all_tests
    index_tests
    index_runtime_acceptance_test
    json_stats_test
    test_json_uint64)

if (MILVUS_UNITY_BUILD)
    # Exclude test files that include custom DataGen overloads
    # (TextMatchTestUtils.h / ConsumerCApiTestUtils.h), global `using namespace`
    # leaks, colliding TU-local helpers/macros, or heavy standalone test TUs.
    set_source_files_properties(
        # ConsumerCApiTestUtils.h & TextMatchTestUtils.h (custom DataGen / helpers)
        ${CMAKE_HOME_DIRECTORY}/src/segcore/load_index_c_test.cpp
        ${CMAKE_HOME_DIRECTORY}/src/segcore/segment_c_test.cpp
        ${CMAKE_HOME_DIRECTORY}/src/grep/SegmentGrepTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/exec/expression/TextMatchCacheTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/exec/expression/ExprCacheFlightTextTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/segcore/SegmentTextFieldLoadTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/segcore/SegmentTextMatchTest.cpp
        # Overlapping TU-local helpers, global `using namespace` leaks, or
        # heavy standalone test TUs on the critical path.
        ${CMAKE_HOME_DIRECTORY}/src/common/OffsetMappingTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/exec/expression/ExprArrayTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/exec/expression/ExprCacheTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/exec/expression/JsonContainsByStatsTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/grep/GrepFaultTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/growing/KnowhereGrowingVectorIndexTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/bsi/BitSlicedIndexInt32Test.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/bsi/BitSlicedIndexWidthsTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/hybrid/HybridIndexBuilderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/inverted/InvertedIndexReaderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/sort/SortedIndexReaderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/scalar/spatial/RTreeIndexReaderTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/index/skipindex_stats/SkipIndexStatsTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/indexbuilder/VectorDiskBuildSessionTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/mmap/VortexColumnTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/monitor/MonitorTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/query/SearchBruteForceSparseTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/segcore/ChunkedSegmentSealedBinlogIndexTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/segcore/ChunkedSegmentSealedStorageV2Test.cpp
        ${CMAKE_HOME_DIRECTORY}/src/segcore/ChunkedSegmentSealedTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/segcore/search_result_export_c_test.cpp
        ${CMAKE_HOME_DIRECTORY}/src/segcore/storagev2translator/GroupChunkTranslatorTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/segcore/vector_index_c_test.cpp
        ${CMAKE_HOME_DIRECTORY}/src/storage/ArrowFileSystemChunkManagerTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/storage/DiskFileManagerTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/storage/IndexEntryWriterTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/storage/LocalChunkManagerTest.cpp
        test_exec.cpp
        test_float16.cpp
        test_iterative_filter.cpp
        test_query.cpp
        test_query_order_by.cpp
        test_search_group_by.cpp
        test_sealed.cpp
        test_storage.cpp
        test_element_filter.cpp
        test_query_group_by.cpp
        test_virtual_pk.cpp
        PROPERTIES SKIP_UNITY_BUILD_INCLUSION ON)

    # Batch unit test TUs to avoid re-parsing internal Milvus headers
    # (SegmentInterface, ChunkedSegmentSealedImpl, Expr, DataGen, etc.)
    # hundreds of times.
    foreach(_ut_unity_target all_tests index_tests json_stats_test)
        set_target_properties(${_ut_unity_target} PROPERTIES
            UNITY_BUILD ON
            UNITY_BUILD_BATCH_SIZE 12)
    endforeach()
endif()

if (MILVUS_USE_PCH)
    # Files that define preprocessor macros BEFORE their first #include
    # (e.g. NOT_COMPILE_FOR_SWIG for Knowhere IndexNode ABI layout, or
    # grep C API fault-injection remapping) must not reuse a PCH compiled
    # without those definitions.
    set_source_files_properties(
        ${CMAKE_HOME_DIRECTORY}/src/index/growing/KnowhereGrowingVectorIndexTest.cpp
        ${CMAKE_HOME_DIRECTORY}/src/grep/GrepFaultTest.cpp
        PROPERTIES SKIP_PRECOMPILE_HEADERS ON)

    set(MILVUS_TEST_PCH_HEADERS
        $<$<COMPILE_LANGUAGE:CXX>:${CMAKE_HOME_DIRECTORY}/cmake/milvus_test_pch.hxx>
    )
    if (CMAKE_VERSION VERSION_GREATER_EQUAL "3.22")
        # Build the test PCH on a dedicated single-file OBJECT target with -fPIE
        # (matching executable targets under -Werror=invalid-pch). Using a
        # dedicated donor avoids serializing index_tests and sibling test
        # executables behind all_tests' link step in Ninja.
        add_library(milvus_test_pch OBJECT EXCLUDE_FROM_ALL
            ${CMAKE_HOME_DIRECTORY}/cmake/milvus_pch_stub.cpp)
        set_target_properties(milvus_test_pch PROPERTIES
            POSITION_INDEPENDENT_CODE OFF
            UNITY_BUILD OFF)
        target_link_libraries(milvus_test_pch PRIVATE
            GTest::gtest
            GTest::gmock
            $<COMPILE_ONLY:milvus_core>
            milvus_conan_deps
            knowhere
            milvus-storage
            AWS::aws-crt-cpp)
        if (CMAKE_POSITION_INDEPENDENT_CODE AND NOT WIN32)
            target_compile_options(milvus_test_pch PRIVATE
                $<$<COMPILE_LANGUAGE:CXX>:-fPIE>)
        endif()
        target_precompile_headers(milvus_test_pch PRIVATE ${MILVUS_TEST_PCH_HEADERS})
        if (MILVUS_PCH_CXX_COMPILER_LAUNCHER)
            set_property(TARGET milvus_test_pch PROPERTY
                CXX_COMPILER_LAUNCHER "${MILVUS_PCH_CXX_COMPILER_LAUNCHER}")
        endif()
        foreach(_ut_target ${MILVUS_UT_ACCEL_TARGETS})
            target_precompile_headers(${_ut_target} REUSE_FROM milvus_test_pch)
            if (MILVUS_PCH_CXX_COMPILER_LAUNCHER)
                set_property(TARGET ${_ut_target} PROPERTY
                    CXX_COMPILER_LAUNCHER "${MILVUS_PCH_CXX_COMPILER_LAUNCHER}")
            endif()
        endforeach()
    else()
        foreach(_ut_target ${MILVUS_UT_ACCEL_TARGETS})
            target_precompile_headers(${_ut_target} PRIVATE ${MILVUS_TEST_PCH_HEADERS})
            if (MILVUS_PCH_CXX_COMPILER_LAUNCHER)
                set_property(TARGET ${_ut_target} PROPERTY
                    CXX_COMPILER_LAUNCHER "${MILVUS_PCH_CXX_COMPILER_LAUNCHER}")
            endif()
        endforeach()
    endif()
endif()
