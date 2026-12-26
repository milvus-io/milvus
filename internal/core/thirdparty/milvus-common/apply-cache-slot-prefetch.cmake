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

cmake_minimum_required(VERSION 3.18)
find_package(Git REQUIRED)

# Keep the standalone cmake -P invocation usable in a disposable checkout.
if(NOT DEFINED SOURCE_DIR AND NOT DEFINED OUTPUT_DIR)
    set(SOURCE_DIR "${CMAKE_CURRENT_BINARY_DIR}")
    set(OUTPUT_DIR "${SOURCE_DIR}")
else()
    get_filename_component(source "${SOURCE_DIR}" REALPATH)
    get_filename_component(output "${OUTPUT_DIR}" REALPATH)
    string(FIND "${source}/" "${output}/" overlap)
    if(NOT SOURCE_DIR OR NOT OUTPUT_DIR OR overlap EQUAL 0 OR IS_SYMLINK "${OUTPUT_DIR}")
        message(FATAL_ERROR "Expected separate milvus-common source and output directories")
    endif()
endif()

# Only stage the dependency's build inputs. Copy files individually so a
# symlink in a local checkout cannot redirect a patch into the original tree.
string(RANDOM LENGTH 12 suffix)
set(stage "${CMAKE_CURRENT_BINARY_DIR}/milvus-common-stage-${suffix}")
file(GLOB_RECURSE inputs RELATIVE "${SOURCE_DIR}"
     "${SOURCE_DIR}/include/*" "${SOURCE_DIR}/src/*" "${SOURCE_DIR}/test/*")
foreach(path IN ITEMS CMakeLists.txt ${inputs})
    get_filename_component(input "${SOURCE_DIR}/${path}" REALPATH)
    configure_file("${input}" "${stage}/${path}" COPYONLY)
endforeach()

# The build directory can be inside the Milvus Git worktree. git apply run
# in a subdirectory of a repository silently skips paths outside its prefix.
unset(ENV{GIT_DIR})
unset(ENV{GIT_WORK_TREE})
set(ENV{GIT_CEILING_DIRECTORIES} "${CMAKE_CURRENT_BINARY_DIR}")
set(git_apply "${GIT_EXECUTABLE}" -C "${stage}" apply)
set(base "${CMAKE_CURRENT_LIST_DIR}/cache-slot.patch")
set(fixes "${CMAKE_CURRENT_LIST_DIR}/cache-slot-fixes.patch")

function(apply_patch patch)
    execute_process(COMMAND ${git_apply} ${ARGN} "${patch}" RESULT_VARIABLE result)
    if(NOT result STREQUAL "0")
        file(REMOVE_RECURSE "${stage}")
        message(FATAL_ERROR "Failed to apply ${patch}")
    endif()
endfunction()

# A checkout may already have either or both patches. Undo the second layer
# in the scratch copy first, since it can change context in the first one.
execute_process(COMMAND ${git_apply} --reverse --check "${fixes}"
                RESULT_VARIABLE has_fixes ERROR_QUIET)
if(has_fixes STREQUAL "0")
    apply_patch("${fixes}" --reverse)
endif()
execute_process(COMMAND ${git_apply} --directory=include --reverse --check "${base}"
                RESULT_VARIABLE has_base ERROR_QUIET)
if(NOT has_base STREQUAL "0")
    apply_patch("${base}" --directory=include)
endif()
configure_file("${CMAKE_CURRENT_LIST_DIR}/StreamingTranslator.h"
               "${stage}/include/cachinglayer/StreamingTranslator.h" COPYONLY)
apply_patch("${fixes}")

# Publish only after both patches succeed. COPYONLY preserves timestamps on
# unchanged files. Upstream globs src/*.cpp, so remove obsolete copies, but
# only those previously published by this script.
file(GLOB_RECURSE outputs RELATIVE "${stage}" "${stage}/*")
if(NOT SOURCE_DIR STREQUAL OUTPUT_DIR)
    set(manifest ".milvus-common-files")
    if(EXISTS "${OUTPUT_DIR}/${manifest}")
        file(READ "${OUTPUT_DIR}/${manifest}" previous)
        file(GLOB_RECURSE existing RELATIVE "${OUTPUT_DIR}" "${OUTPUT_DIR}/*")
        foreach(path IN LISTS existing)
            if(path IN_LIST previous AND NOT path IN_LIST outputs)
                file(REMOVE "${OUTPUT_DIR}/${path}")
            endif()
        endforeach()
    endif()
    file(WRITE "${stage}/${manifest}" "${outputs}")
    list(APPEND outputs "${manifest}")
endif()
foreach(path IN LISTS outputs)
    configure_file("${stage}/${path}" "${OUTPUT_DIR}/${path}" COPYONLY)
endforeach()
file(REMOVE_RECURSE "${stage}")
