#-------------------------------------------------------------------------------
# Copyright (C) 2019-2020 Zilliz. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software distributed under the License
# is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and limitations under the License.
#-------------------------------------------------------------------------------

milvus_add_pkg_config("milvus-common")
set_property(DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR} PROPERTY INCLUDE_DIRECTORIES "")
set( MILVUS-COMMON-VERSION 9c892dbdffff6de35f3e23bd65681ebb932f21da )
set( GIT_REPOSITORY "https://github.com/zilliztech/milvus-common.git")

message(STATUS "milvus-common repo: ${GIT_REPOSITORY}")
message(STATUS "milvus-common version: ${MILVUS-COMMON-VERSION}")

message(STATUS "Building milvus-common-${MILVUS-COMMON-VERSION} from source")
message(STATUS ${CMAKE_BUILD_TYPE})

# Defer add_subdirectory until we have patched a private copy. A source
# override and disconnected builds both bypass FetchContent's PATCH_COMMAND.
FetchContent_Declare(
        milvus-common
        GIT_REPOSITORY  ${GIT_REPOSITORY}
        GIT_TAG         ${MILVUS-COMMON-VERSION}
        SOURCE_SUBDIR   _populate_only
        SOURCE_DIR      ${CMAKE_CURRENT_BINARY_DIR}/milvus-common-src
        BINARY_DIR      ${CMAKE_CURRENT_BINARY_DIR}/milvus-common-build
        DOWNLOAD_DIR    ${THIRDPARTY_DOWNLOAD_PATH} )

FetchContent_MakeAvailable( milvus-common )

if(TARGET milvus-common OR NOT EXISTS "${milvus-common_SOURCE_DIR}/CMakeLists.txt")
    message(FATAL_ERROR "milvus-common requires patchable sources. Set "
            "FETCHCONTENT_SOURCE_DIR_MILVUS-COMMON to a checkout of ${MILVUS-COMMON-VERSION}.")
endif()

set(common_patched_dir "${CMAKE_CURRENT_BINARY_DIR}/milvus-common-patched")
set(common_patch_script "${CMAKE_CURRENT_SOURCE_DIR}/apply-cache-slot-prefetch.cmake")
file(GLOB_RECURSE common_inputs CONFIGURE_DEPENDS
     "${milvus-common_SOURCE_DIR}/include/*" "${milvus-common_SOURCE_DIR}/src/*"
     "${milvus-common_SOURCE_DIR}/test/*")
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS
             ${common_inputs} "${milvus-common_SOURCE_DIR}/CMakeLists.txt"
             "${common_patch_script}" "${CMAKE_CURRENT_SOURCE_DIR}/StreamingTranslator.h"
             "${CMAKE_CURRENT_SOURCE_DIR}/cache-slot.patch"
             "${CMAKE_CURRENT_SOURCE_DIR}/cache-slot-fixes.patch")
execute_process(
    COMMAND "${CMAKE_COMMAND}" "-DSOURCE_DIR=${milvus-common_SOURCE_DIR}"
            "-DOUTPUT_DIR=${common_patched_dir}" -P "${common_patch_script}"
    WORKING_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}"
    RESULT_VARIABLE patch_result)
if(NOT patch_result STREQUAL "0")
    message(FATAL_ERROR "Failed to prepare milvus-common from ${milvus-common_SOURCE_DIR}. "
            "Use a clean checkout of ${MILVUS-COMMON-VERSION} or unset FETCHCONTENT_SOURCE_DIR_MILVUS-COMMON.")
endif()

add_subdirectory("${common_patched_dir}" "${milvus-common_BINARY_DIR}")
set(MILVUS_COMMON_INCLUDE_DIR "${common_patched_dir}/include" CACHE INTERNAL "Path to milvus-common include directory")

# The source-built target does not carry interface include directories (its own
# CMakeLists uses directory-level include_directories), but every consumer of
# the target needs them to resolve milvus-common's public headers. Dependency
# header paths (fmt, glog, ...) keep flowing through the target's PUBLIC
# linkage, matching what the Conan config exposed via transitive_headers.
target_include_directories(milvus-common INTERFACE ${MILVUS_COMMON_INCLUDE_DIR})

# Compatibility shim: the vendored knowhere and milvus-storage checkouts still
# call find_package(milvus-common) and link milvus-common::milvus-common, which
# the Conan CMakeDeps config used to provide. Route those lookups to the
# source-built target instead. This only takes effect when no real
# milvus-common config (Conan CMakeDeps or a user-provided one) is already
# visible: a project-level milvus-common_DIR must not be silently clobbered,
# so we only write the cache entry when it is not already defined.
set( MILVUS_COMMON_COMPAT_DIR ${CMAKE_CURRENT_BINARY_DIR}/milvus-common-compat )
configure_file( milvus-commonConfig.cmake.in
                "${MILVUS_COMMON_COMPAT_DIR}/milvus-commonConfig.cmake" @ONLY )
if( NOT DEFINED CACHE{milvus-common_DIR} )
    set( milvus-common_DIR "${MILVUS_COMMON_COMPAT_DIR}" CACHE PATH
         "Compat config for the source-built milvus-common" )
endif()
