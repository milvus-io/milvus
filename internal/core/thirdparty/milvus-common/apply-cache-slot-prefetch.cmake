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

find_package(Git REQUIRED)
set(patch_file "${CMAKE_CURRENT_LIST_DIR}/cache-slot.patch")

# FetchContent may re-run the patch step against a populated checkout.
execute_process(
    COMMAND "${GIT_EXECUTABLE}" apply --directory=include --reverse --check "${patch_file}"
    RESULT_VARIABLE already_applied
    OUTPUT_QUIET
    ERROR_QUIET)
if(NOT already_applied STREQUAL "0")
    execute_process(
        COMMAND "${GIT_EXECUTABLE}" apply --directory=include "${patch_file}"
        RESULT_VARIABLE patch_result)
    if(NOT patch_result STREQUAL "0")
        message(FATAL_ERROR "Failed to apply ${patch_file}: ${patch_result}")
    endif()
endif()

configure_file("${CMAKE_CURRENT_LIST_DIR}/StreamingTranslator.h"
               "${CMAKE_CURRENT_BINARY_DIR}/include/cachinglayer/StreamingTranslator.h"
               COPYONLY)
