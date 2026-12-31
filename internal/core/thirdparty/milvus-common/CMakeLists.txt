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
set( MILVUS-COMMON-VERSION 2d0a6d5bf253add848bb41282f2f4dd8e834d6c9 )
set( GIT_REPOSITORY "https://github.com/zilliztech/milvus-common.git")

message(STATUS "milvus-common repo: ${GIT_REPOSITORY}")
message(STATUS "milvus-common version: ${MILVUS-COMMON-VERSION}")

message(STATUS "Building milvus-common-${MILVUS-COMMON-VERSION} from source")
message(STATUS ${CMAKE_BUILD_TYPE})

# Type relative -D paths before using them from a different working directory.
# In a function, even pre-CMP0126 CMake keeps a parent's normal override intact.
function(milvus_common_init_source_override)
    set(FETCHCONTENT_SOURCE_DIR_MILVUS-COMMON "" CACHE PATH "Local milvus-common checkout")
endfunction()
milvus_common_init_source_override()

# milvus-storage calls FetchContent_MakeAvailable(milvus-common) again and
# exports its source directory to every consumer. Keep the raw checkout private.
set(common_source_dir "${FETCHCONTENT_SOURCE_DIR_MILVUS-COMMON}")
if(NOT common_source_dir)
    # A new FetchContent name gets new clone stamps. Never re-clone over an
    # older build's checkout. Fully disconnected builds can still reuse it.
    set(common_checkout "${CMAKE_CURRENT_BINARY_DIR}/upstream/milvus-common-src")
    if(FETCHCONTENT_FULLY_DISCONNECTED AND NOT EXISTS "${common_checkout}/CMakeLists.txt")
        set(common_checkout "${CMAKE_CURRENT_BINARY_DIR}/milvus-common-src")
    endif()
    if(FETCHCONTENT_UPDATES_DISCONNECTED_MILVUS-COMMON)
        set(FETCHCONTENT_UPDATES_DISCONNECTED ON)
    endif()
    FetchContent_Declare(
            milvus-common-upstream
            GIT_REPOSITORY  ${GIT_REPOSITORY}
            GIT_TAG         ${MILVUS-COMMON-VERSION}
            SOURCE_SUBDIR   _populate_only
            SOURCE_DIR      "${common_checkout}"
            DOWNLOAD_DIR    ${THIRDPARTY_DOWNLOAD_PATH} )
    FetchContent_MakeAvailable(milvus-common-upstream)
    set(common_source_dir "${milvus-common-upstream_SOURCE_DIR}")
endif()

if(TARGET milvus-common OR TARGET milvus-common::milvus-common OR NOT EXISTS "${common_source_dir}/CMakeLists.txt")
    message(FATAL_ERROR "milvus-common requires patchable sources and cannot mix with a pre-existing "
            "milvus-common target. Set FETCHCONTENT_SOURCE_DIR_MILVUS-COMMON to a checkout of "
            "${MILVUS-COMMON-VERSION} and remove any external milvus-common package.")
endif()

set(common_patched_dir "${CMAKE_CURRENT_BINARY_DIR}/milvus-common-patched")
set(common_patch_script "${CMAKE_CURRENT_SOURCE_DIR}/apply-cache-slot-prefetch.cmake")
file(GLOB_RECURSE common_inputs CONFIGURE_DEPENDS
     "${common_source_dir}/include/*" "${common_source_dir}/src/*"
     "${common_source_dir}/test/*")
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS
             ${common_inputs} "${common_source_dir}/CMakeLists.txt"
             "${common_patch_script}" "${CMAKE_CURRENT_SOURCE_DIR}/StreamingTranslator.h"
             "${CMAKE_CURRENT_SOURCE_DIR}/cache-slot.patch"
             "${CMAKE_CURRENT_SOURCE_DIR}/cache-slot-fixes.patch")
execute_process(
    COMMAND "${CMAKE_COMMAND}" "-DSOURCE_DIR=${common_source_dir}"
            "-DOUTPUT_DIR=${common_patched_dir}" -P "${common_patch_script}"
    WORKING_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}"
    RESULT_VARIABLE patch_result)
if(NOT patch_result STREQUAL "0")
    message(FATAL_ERROR "Failed to prepare milvus-common from ${common_source_dir}. "
            "Use a clean checkout of ${MILVUS-COMMON-VERSION} or unset FETCHCONTENT_SOURCE_DIR_MILVUS-COMMON.")
endif()

# Shadow the typed cache entry locally. The next configure must still read
# the original checkout as its patch input.
set(FETCHCONTENT_SOURCE_DIR_MILVUS-COMMON "${common_patched_dir}")
FetchContent_Declare(milvus-common
        SOURCE_DIR "${common_patched_dir}"
        BINARY_DIR "${CMAKE_CURRENT_BINARY_DIR}/milvus-common-build")
FetchContent_MakeAvailable(milvus-common)
set(MILVUS_COMMON_INCLUDE_DIR "${common_patched_dir}/include" CACHE INTERNAL "Path to milvus-common include directory")

# The source-built target does not carry interface include directories (its own
# CMakeLists uses directory-level include_directories), but every consumer of
# the target needs them to resolve milvus-common's public headers. Dependency
# header paths (fmt, glog, ...) keep flowing through the target's PUBLIC
# linkage, matching what the Conan config exposed via transitive_headers.
target_include_directories(milvus-common INTERFACE ${MILVUS_COMMON_INCLUDE_DIR})

# Route Knowhere/milvus-storage find_package(milvus-common) and
# milvus-common::milvus-common lookups to the patched source-built target.
# Because this build patches OpContext and cache ABI, a pre-existing
# milvus-common_DIR pointing at any other package would cause ABI corruption.
set(MILVUS_COMMON_COMPAT_DIR "${CMAKE_CURRENT_BINARY_DIR}/milvus-common-compat"
    CACHE INTERNAL "Compat config directory for the patched source-built milvus-common")
configure_file(milvus-commonConfig.cmake.in
               "${MILVUS_COMMON_COMPAT_DIR}/milvus-commonConfig.cmake" @ONLY)
get_filename_component(_milvus_common_compat_real "${MILVUS_COMMON_COMPAT_DIR}" REALPATH)
if(milvus-common_DIR)
    get_filename_component(_milvus_common_dir_real "${milvus-common_DIR}" REALPATH)
    if(NOT _milvus_common_dir_real STREQUAL "${_milvus_common_compat_real}")
        message(FATAL_ERROR
                "Conflicting milvus-common_DIR (${milvus-common_DIR}): this build patches "
                "milvus-common from source (${MILVUS_COMMON_INCLUDE_DIR}) and cannot mix with "
                "an external package. Unset milvus-common_DIR or point it to ${MILVUS_COMMON_COMPAT_DIR}.")
    endif()
endif()
set(milvus-common_DIR "${MILVUS_COMMON_COMPAT_DIR}" CACHE PATH
    "Compat config for the source-built milvus-common" FORCE)
