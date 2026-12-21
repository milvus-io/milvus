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

add_executable(fastmem_benchmark FastMemBenchmark.cpp)
target_include_directories(fastmem_benchmark PRIVATE ${CMAKE_HOME_DIRECTORY}/src)
target_link_libraries(fastmem_benchmark PRIVATE benchmark::benchmark)
install(TARGETS fastmem_benchmark DESTINATION benchmark)

# This component benchmark can also be built directly with a C++20 compiler;
# it uses the same membership helper as ScalarIndexSort without storage deps.
add_executable(sorted_int64_lookup_benchmark SortedInt64LookupBenchmark.cpp)
target_include_directories(sorted_int64_lookup_benchmark PRIVATE ${CMAKE_HOME_DIRECTORY}/src)
install(TARGETS sorted_int64_lookup_benchmark DESTINATION benchmark)

# STL_SORT range, ==, !=, IN and NOT IN against a raw int64 column scan.
# main() refuses to run unless built with NDEBUG (CMAKE_BUILD_TYPE=Release).
add_executable(sorted_range_benchmark SortedRangeBenchmark.cpp)
target_include_directories(sorted_range_benchmark PRIVATE
    ${CMAKE_HOME_DIRECTORY}/src
    ${CMAKE_HOME_DIRECTORY}/src/thirdparty
    ${KNOWHERE_INCLUDE_DIR}
    ${MILVUS_STORAGE_INCLUDE_DIR}
    ${MILVUS_COMMON_INCLUDE_DIR})
target_link_libraries(sorted_range_benchmark PRIVATE milvus_core milvus_conan_deps benchmark::benchmark)
if (LINUX)
    # Same XXH symbol collision as the unit-test binaries, see unittest/CMakeLists.txt.
    target_link_options(sorted_range_benchmark PRIVATE "LINKER:--allow-multiple-definition")
endif ()
install(TARGETS sorted_range_benchmark DESTINATION benchmark)
