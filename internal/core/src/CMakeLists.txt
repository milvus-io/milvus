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
set(_MILVUS_SMALL_UNITY_TARGETS)
set(_MILVUS_SMALL_C_OBJECTS)
if (MILVUS_UNITY_BUILD)
    # Merge the 10-11 small/medium modules (1-10 files each) into a single
    # super-unity OBJECT library so they share header parsing & template
    # instantiations across ~2 balanced batches instead of 11+ separate TUs.
    set(_MILVUS_SMALL_UNITY_TARGETS
        milvus_config milvus_plan milvus_clustering milvus_futures
        milvus_monitor milvus_mmap milvus_indexbuilder milvus_query
        milvus_storage_artifact milvus_rescores)
    if (NOT BUILD_UNIT_TEST)
        # When BUILD_UNIT_TEST=ON, milvus_grep adds -DMILVUS_GREP_TEST_HOOKS.
        list(APPEND _MILVUS_SMALL_UNITY_TARGETS milvus_grep)
    endif()

    set(_MILVUS_SMALL_CXX_SRCS)
    set(_MILVUS_SMALL_C_SRCS)
    foreach(_t IN LISTS _MILVUS_SMALL_UNITY_TARGETS)
        set_target_properties(${_t} PROPERTIES EXCLUDE_FROM_ALL TRUE)
        get_target_property(_t_srcs ${_t} SOURCES)
        get_target_property(_t_dir ${_t} SOURCE_DIR)
        foreach(_s IN LISTS _t_srcs)
            if (IS_ABSOLUTE "${_s}")
                set(_abs "${_s}")
            else()
                set(_abs "${_t_dir}/${_s}")
            endif()
            if (_abs MATCHES "\\.c$")
                list(APPEND _MILVUS_SMALL_C_SRCS "${_abs}")
            else()
                list(APPEND _MILVUS_SMALL_CXX_SRCS "${_abs}")
            endif()
        endforeach()
    endforeach()

    add_library(milvus_core_small_unity OBJECT ${_MILVUS_SMALL_CXX_SRCS})
    target_link_libraries(milvus_core_small_unity PUBLIC milvus_conan_deps tantivy_binding)
    if (TARGET install_tantivy_target)
        add_dependencies(milvus_core_small_unity install_tantivy_target)
    endif()
    # Assign sources to fixed unity groups via a deterministic MD5 hash of
    # their repo-relative path rather than list position. This spreads heavy
    # files evenly across groups (avoiding alphabetical clustering) AND ensures
    # that adding, renaming, or deleting a source file in a PR only invalidates
    # its single bucket in ccache instead of shifting every subsequent batch.
    # Bucket counts target ~12-16 files/group to balance cold-build speed,
    # peak per-process RAM in CI pods, and 1-file PR warm-ccache rebuild time.
    function(_milvus_set_balanced_unity target num_groups)
        get_target_property(_srcs ${target} SOURCES)
        get_target_property(_t_dir ${target} SOURCE_DIR)
        list(SORT _srcs)
        foreach(_s IN LISTS _srcs)
            if (IS_ABSOLUTE "${_s}")
                set(_abs "${_s}")
            else()
                set(_abs "${_t_dir}/${_s}")
            endif()
            get_source_file_property(_skip "${_abs}" TARGET_DIRECTORY ${target} SKIP_UNITY_BUILD_INCLUSION)
            if (NOT _skip)
                file(RELATIVE_PATH _rel "${CMAKE_CURRENT_SOURCE_DIR}" "${_abs}")
                string(MD5 _hash "${_rel}")
                string(SUBSTRING "${_hash}" 0 4 _hex)
                math(EXPR _g "0x${_hex} % ${num_groups}")
                set_source_files_properties("${_abs}" TARGET_DIRECTORY ${target} PROPERTIES
                    UNITY_GROUP "${target}_g${_g}")
            endif()
        endforeach()
        set_target_properties(${target} PROPERTIES
            UNITY_BUILD ON
            UNITY_BUILD_MODE GROUP)
    endfunction()

    _milvus_set_balanced_unity(milvus_core_small_unity 4)

    if (_MILVUS_SMALL_C_SRCS)
        add_library(milvus_core_small_c OBJECT ${_MILVUS_SMALL_C_SRCS})
        target_link_libraries(milvus_core_small_c PUBLIC milvus_conan_deps)
        set(_MILVUS_SMALL_C_OBJECTS $<TARGET_OBJECTS:milvus_core_small_c>)
    endif()

    _milvus_set_balanced_unity(milvus_common 2)
    _milvus_set_balanced_unity(milvus_storage 3)
    _milvus_set_balanced_unity(milvus_segcore 4)
    _milvus_set_balanced_unity(milvus_exec 4)
    _milvus_set_balanced_unity(milvus_index 5)
    if (BUILD_UNIT_TEST)
        set_target_properties(milvus_grep PROPERTIES
            UNITY_BUILD ON
            UNITY_BUILD_BATCH_SIZE 16)
    endif()
endif()

# ---- Precompiled Headers (PCH) ----
# Compile the shared PCH once in `milvus_pch` and reuse it across all compatible
# OBJECT libraries via REUSE_FROM (CMake >= 3.22), eliminating 15x redundant PCH
# builds and ~1.5 GB of duplicate .gch output. Fall back to per-target PCH on
# older CMake versions.
if (MILVUS_USE_PCH)
    # Use generator expression to apply PCH only for C++ compilation.
    # The project enables both C and CXX languages; without this guard
    # CMake would also generate a C PCH containing C++ headers, which fails.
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
    if (NOT BUILD_UNIT_TEST)
        list(APPEND MILVUS_PCH_TARGETS milvus_grep)
    endif()
    if (TARGET milvus_core_small_unity)
        list(APPEND MILVUS_PCH_TARGETS milvus_core_small_unity)
    endif()

    if (CMAKE_VERSION VERSION_GREATER_EQUAL 3.22)
        add_library(milvus_pch OBJECT
            ${CMAKE_CURRENT_SOURCE_DIR}/../cmake/milvus_pch_anchor.cpp)
        target_link_libraries(milvus_pch PUBLIC milvus_conan_deps)
        target_precompile_headers(milvus_pch PRIVATE ${MILVUS_PCH_HEADERS})
        if (MILVUS_PCH_CXX_COMPILER_LAUNCHER)
            set_property(TARGET milvus_pch PROPERTY
                CXX_COMPILER_LAUNCHER "${MILVUS_PCH_CXX_COMPILER_LAUNCHER}")
        endif()
        foreach(_target ${MILVUS_PCH_TARGETS})
            target_precompile_headers(${_target} REUSE_FROM milvus_pch)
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

if (MILVUS_UNITY_BUILD)
    # Order longest-compiling targets first (LPT scheduling) so Ninja dispatches
    # heavy exec/index/segcore TUs immediately after milvus_pch completes and
    # packs shorter targets into the tail instead of stalling on a late straggler.
    set(_MILVUS_CORE_OBJECTS
        $<TARGET_OBJECTS:milvus_pb>
        $<TARGET_OBJECTS:milvus_exec>
        $<TARGET_OBJECTS:milvus_index>
        $<TARGET_OBJECTS:milvus_segcore>
        $<TARGET_OBJECTS:milvus_core_small_unity>
        ${_MILVUS_SMALL_C_OBJECTS}
        $<TARGET_OBJECTS:milvus_storage>
        $<TARGET_OBJECTS:milvus_common>
        $<TARGET_OBJECTS:milvus_bitset>
        $<TARGET_OBJECTS:milvus_minhash>
    )
    if (BUILD_UNIT_TEST)
        list(APPEND _MILVUS_CORE_OBJECTS $<TARGET_OBJECTS:milvus_grep>)
    endif()
else()
    set(_MILVUS_CORE_OBJECTS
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
endif()

add_library(milvus_core SHARED ${_MILVUS_CORE_OBJECTS})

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
