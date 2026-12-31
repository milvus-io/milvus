# Licensed to the LF AI & Data foundation under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

if(WITH_GPU AND NOT INDEX_ENGINE STREQUAL "cardinal")
    project(core CXX C CUDA)
else()
    project(core CXX C)
endif()

option( EMBEDDED_MILVUS "Enable embedded Milvus" OFF )
if ( EMBEDDED_MILVUS )
    add_compile_definitions( EMBEDDED_MILVUS )
endif()

include_directories(${MILVUS_ENGINE_SRC})
include_directories(${MILVUS_THIRDPARTY_SRC})

include_directories(
    ${KNOWHERE_INCLUDE_DIR}
    ${SIMDJSON_INCLUDE_DIR}
    ${TANTIVY_INCLUDE_DIR}
    ${MILVUS_STORAGE_INCLUDE_DIR}
)

# Conan dependency targets shared between milvus_conan_deps (for object library
# include propagation) and LINK_TARGETS (for milvus_core final linking).
set(CONAN_TARGETS
    protobuf::libprotobuf
    glog::glog
    gflags
    Folly::folly
    RocksDB::rocksdb-shared
    arrow::arrow
    gRPC::grpc++
    opentelemetry-cpp::opentelemetry-cpp
    google-cloud-cpp::google-cloud-cpp
    prometheus-cpp::prometheus-cpp
    yaml-cpp
    nlohmann_json::nlohmann_json
    fmt::fmt
    re2::re2
    OpenSSL::SSL
    OpenSSL::Crypto
    CURL::libcurl
    ZLIB::ZLIB
    lz4::lz4
    zstd::libzstd_static
    Snappy::snappy
    roaring::roaring
    marisa::marisa
    GEOS::geos_c
    ICU::uc
    xxHash::xxhash
    TBB::tbb
    libsodium::libsodium
    double-conversion::double-conversion
    xsimd
    unordered_dense::unordered_dense
    abseil::abseil
    mongo::bson_shared
    simde::simde
    milvus-common
    LibLZMA::LibLZMA
    RdKafka::rdkafka++
    googleapis::googleapis
    boost::boost
    libavrocpp::libavrocpp
    aws-sdk-cpp::aws-sdk-cpp
    Azure::azure-core
)

if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    list(APPEND CONAN_TARGETS liburing::liburing)
endif()

# Interface library to propagate Conan include directories to object libraries.
# In Conan 1, conan_basic_setup() set global include dirs. In Conan 2, includes
# are per-target, so object libraries need explicit linkage to get include paths.
add_library(milvus_conan_deps INTERFACE)
target_link_libraries(milvus_conan_deps INTERFACE ${CONAN_TARGETS})
# Azure SDK recipe doesn't set includedirs on components in Conan 2.x.
# Locate azure headers via CMAKE_INCLUDE_PATH (set by conan_toolchain.cmake).
# NO_CACHE prevents stale NOTFOUND results across cmake reconfigures.
find_path(_AZURE_INCLUDE_DIR azure/core.hpp NO_CACHE)
if(_AZURE_INCLUDE_DIR)
    target_include_directories(milvus_conan_deps INTERFACE "${_AZURE_INCLUDE_DIR}")
endif()

add_subdirectory( pb )
add_subdirectory( config )
add_subdirectory( common )
add_subdirectory( grep )
add_subdirectory( mmap )
add_subdirectory( monitor )
add_subdirectory( storage )
add_subdirectory( index )
add_subdirectory( query )
add_subdirectory( segcore )
add_subdirectory( indexbuilder )
add_subdirectory( clustering )
add_subdirectory( exec )
add_subdirectory( bitset )
add_subdirectory( futures )
add_subdirectory( rescores )
add_subdirectory( plan )
add_subdirectory( minhash )

milvus_add_pkg_config("milvus_core")

# Keep unity builds scoped to first-party code. Enabling CMAKE_UNITY_BUILD
# globally also changes vendored targets (notably Knowhere/FAISS), which contain
# translation-unit-local symbols that collide when their sources are merged.
# Protobuf-generated sources are not unity-compatible.
if (MILVUS_UNITY_BUILD)
    foreach(_target
        milvus_common milvus_monitor milvus_grep milvus_mmap
        milvus_storage milvus_storage_artifact milvus_query milvus_segcore
        milvus_indexbuilder milvus_clustering milvus_exec milvus_futures
        milvus_rescores)
        set_target_properties(${_target} PROPERTIES
            UNITY_BUILD ON
            UNITY_BUILD_BATCH_SIZE 12)
    endforeach()

    # For milvus_index, per-family {Artifact, Builder, Reader} groups are
    # assigned in src/index/CMakeLists.txt using UNITY_BUILD_MODE GROUP so
    # families do not collide on shared TU-local helper names in *Loader.cpp.
    set_target_properties(milvus_index PROPERTIES
        UNITY_BUILD ON
        UNITY_BUILD_MODE GROUP)
endif()

# ---- Precompiled Headers (PCH) ----
# Compile one shared PCH (milvus_core_pch) and reuse it across all eligible
# OBJECT targets via REUSE_FROM (CMake >= 3.22), avoiding 15x duplicate PCH
# compilation and making it profitable to precompile heavy stable headers
# (folly, protobuf, arrow, simdjson, knowhere, cachinglayer, milvus-storage).
if (MILVUS_USE_PCH)
    set(MILVUS_PCH_HEADERS
        $<$<COMPILE_LANGUAGE:CXX>:${CMAKE_CURRENT_SOURCE_DIR}/../cmake/milvus_pch.hxx>
    )
    # NOTE: milvus_bitset and milvus_minhash are excluded because they contain
    # source files compiled with special target flags (-mavx512f, -march=armv8-a+sve)
    # which are incompatible with PCH compiled under default target features.
    set(MILVUS_PCH_TARGETS
        milvus_common milvus_config milvus_monitor milvus_storage
        milvus_storage_artifact milvus_index
        milvus_mmap milvus_query milvus_segcore milvus_indexbuilder milvus_clustering
        milvus_exec milvus_futures milvus_rescores
        milvus_plan)

    if (CMAKE_VERSION VERSION_GREATER_EQUAL "3.22")
        add_library(milvus_core_pch OBJECT
            ${CMAKE_CURRENT_SOURCE_DIR}/../cmake/milvus_pch_stub.cpp)
        target_link_libraries(milvus_core_pch PRIVATE milvus_conan_deps)
        target_precompile_headers(milvus_core_pch PRIVATE ${MILVUS_PCH_HEADERS})
        if (MILVUS_PCH_CXX_COMPILER_LAUNCHER)
            set_property(TARGET milvus_core_pch PROPERTY
                CXX_COMPILER_LAUNCHER "${MILVUS_PCH_CXX_COMPILER_LAUNCHER}")
        endif()
        foreach(_target ${MILVUS_PCH_TARGETS})
            target_precompile_headers(${_target} REUSE_FROM milvus_core_pch)
            if (MILVUS_PCH_CXX_COMPILER_LAUNCHER)
                set_property(TARGET ${_target} PROPERTY
                    CXX_COMPILER_LAUNCHER "${MILVUS_PCH_CXX_COMPILER_LAUNCHER}")
            endif()
        endforeach()
    else()
        foreach(_target ${MILVUS_PCH_TARGETS})
            target_precompile_headers(${_target} PRIVATE ${MILVUS_PCH_HEADERS})
            if (MILVUS_PCH_CXX_COMPILER_LAUNCHER)
                set_property(TARGET ${_target} PROPERTY
                    CXX_COMPILER_LAUNCHER "${MILVUS_PCH_CXX_COMPILER_LAUNCHER}")
            endif()
        endforeach()
    endif()
endif()

add_library(milvus_core SHARED
    $<TARGET_OBJECTS:milvus_pb>
    $<TARGET_OBJECTS:milvus_config>
    $<TARGET_OBJECTS:milvus_common>
    $<TARGET_OBJECTS:milvus_grep>
    $<TARGET_OBJECTS:milvus_mmap>
    $<TARGET_OBJECTS:milvus_monitor>
    $<TARGET_OBJECTS:milvus_storage>
    $<TARGET_OBJECTS:milvus_storage_artifact>
    $<TARGET_OBJECTS:milvus_index>
    $<TARGET_OBJECTS:milvus_query>
    $<TARGET_OBJECTS:milvus_segcore>
    $<TARGET_OBJECTS:milvus_indexbuilder>
    $<TARGET_OBJECTS:milvus_clustering>
    $<TARGET_OBJECTS:milvus_exec>
    $<TARGET_OBJECTS:milvus_bitset>
    $<TARGET_OBJECTS:milvus_futures>
    $<TARGET_OBJECTS:milvus_rescores>
    $<TARGET_OBJECTS:milvus_plan>
    $<TARGET_OBJECTS:milvus_minhash>
)

set(LINK_TARGETS
    boost_bitset_ext
    simdjson
    tantivy_binding
    knowhere
    libsais
    milvus-storage
    ${OpenMP_CXX_FLAGS}
    ${CONAN_TARGETS}
    )

if (BUILD_SERVER_COVERAGE)
    target_sources(milvus_core PRIVATE coverage/coverage.cpp)
endif()

target_link_libraries(milvus_core ${LINK_TARGETS})
milvus_check_aws_runtime(milvus_core)
if(TARGET milvus-storage_aws_runtime_check)
    add_dependencies(milvus_core milvus-storage_aws_runtime_check)
endif()

install(TARGETS milvus_core DESTINATION "${CMAKE_INSTALL_LIBDIR}")
