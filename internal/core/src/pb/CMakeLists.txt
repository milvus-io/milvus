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

find_package(Protobuf REQUIRED)

add_source_at_current_directory_recursively()
add_library(milvus_pb OBJECT ${SOURCE_FILES})
target_link_libraries(milvus_pb PUBLIC milvus_conan_deps)

# Limit the cheaper protobuf flags to Release so debug, coverage and sanitizer builds
# keep their toolchain settings.
if (CMAKE_CXX_COMPILER_ID MATCHES "^(GNU|Clang|AppleClang)$" AND
    NOT BUILD_COVERAGE AND NOT BUILD_SERVER_COVERAGE AND MILVUS_SANITIZER STREQUAL "none")
    target_compile_options(milvus_pb PRIVATE "$<$<CONFIG:Release>:-O2>")
    if (NOT MILVUS_USE_SPLIT_DWARF)
        target_compile_options(milvus_pb PRIVATE "$<$<CONFIG:Release>:-g0>")
    endif()
    # Segcore only needs descriptor registration for these RPC messages.
    set(_PB_COLD_RPC_SRCS
        milvus.pb.cc
        internal.pb.cc
        index_coord.pb.cc
        msg.pb.cc
        feder.pb.cc
        rg.pb.cc)
    foreach(_pb_src IN LISTS _PB_COLD_RPC_SRCS)
        if (EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/${_pb_src}")
            set_source_files_properties(${_pb_src} PROPERTIES
                COMPILE_OPTIONS "$<$<CONFIG:Release>:-O0>")
        endif()
    endforeach()
endif()
