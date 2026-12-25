# Licensed to the LF AI & Data foundation under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

include_guard(GLOBAL)

# Apply after target creation so new first-party targets inherit the checks
# without changing third-party build flags or generated protobuf sources.
function(milvus_enable_cpp_compile_checks directory)
    if(directory STREQUAL "${MILVUS_SOURCE_DIR}/src/pb")
        return()
    endif()

    set(check_flags)
    if(CMAKE_CXX_COMPILER_ID MATCHES "^(GNU|Clang|AppleClang)$")
        list(APPEND check_flags
            "$<$<COMPILE_LANGUAGE:CXX>:-Werror=return-type>"
            "$<$<COMPILE_LANGUAGE:CXX>:-Werror=delete-non-virtual-dtor>"
            "$<$<COMPILE_LANGUAGE:CXX>:-Werror=uninitialized>"
            "$<$<COMPILE_LANGUAGE:CXX>:-Werror=sizeof-pointer-memaccess>"
            "$<$<COMPILE_LANGUAGE:CXX>:-Werror=memset-transposed-args>"
            "$<$<COMPILE_LANGUAGE:CXX>:-Werror=shift-count-overflow>"
            "$<$<COMPILE_LANGUAGE:CXX>:-Werror=div-by-zero>"
            "$<$<COMPILE_LANGUAGE:CXX>:-Werror=format>"
            "$<$<COMPILE_LANGUAGE:CXX>:-Werror=misleading-indentation>"
            "$<$<COMPILE_LANGUAGE:CXX>:-Werror=switch>"
            "$<$<COMPILE_LANGUAGE:CXX>:-Werror=pessimizing-move>"
            "$<$<COMPILE_LANGUAGE:CXX>:-Werror=non-virtual-dtor>"
            "$<$<COMPILE_LANGUAGE:CXX>:-Werror=vla>"
            "$<$<COMPILE_LANGUAGE:CXX>:-Werror=implicit-fallthrough>")
    endif()
    if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
        list(APPEND check_flags
            "$<$<COMPILE_LANGUAGE:CXX>:-Werror=return-local-addr>"
            "$<$<COMPILE_LANGUAGE:CXX>:-Wno-error=maybe-uninitialized>")
    elseif(CMAKE_CXX_COMPILER_ID MATCHES "^(Clang|AppleClang)$")
        list(APPEND check_flags
            "$<$<COMPILE_LANGUAGE:CXX>:-Werror=overloaded-virtual>"
            "$<$<COMPILE_LANGUAGE:CXX>:-Werror=return-stack-address>")
    endif()
    if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
        list(APPEND check_flags
            "$<$<COMPILE_LANGUAGE:CXX>:-Werror=narrowing>"
            "$<$<COMPILE_LANGUAGE:CXX>:-Werror=invalid-pch>")
    endif()
    if(NOT check_flags)
        return()
    endif()

    get_property(targets DIRECTORY "${directory}" PROPERTY BUILDSYSTEM_TARGETS)
    foreach(target IN LISTS targets)
        get_target_property(type "${target}" TYPE)
        if(type MATCHES "^(OBJECT_LIBRARY|STATIC_LIBRARY|SHARED_LIBRARY|MODULE_LIBRARY|EXECUTABLE)$")
            target_compile_options("${target}" PRIVATE ${check_flags})
        endif()
    endforeach()
    get_property(children DIRECTORY "${directory}" PROPERTY SUBDIRECTORIES)
    foreach(child IN LISTS children)
        milvus_enable_cpp_compile_checks("${child}")
    endforeach()
endfunction()
