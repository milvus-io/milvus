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

add_source_at_current_directory_recursively()
# Keep the C file out of targets reusing the C++ precompiled header.
list(REMOVE_ITEM SOURCE_FILES Murmur3.c)
add_library(milvus_murmur3 OBJECT Murmur3.c)
target_link_libraries(milvus_murmur3 PRIVATE milvus_conan_deps)
milvus_add_small_module(milvus_rescores ${SOURCE_FILES})
