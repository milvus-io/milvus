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
# retrieve_result_export_c.cpp and search_result_export_c.cpp define overlapping
# translation-unit-local helpers; keep retrieve_result_export_c.cpp separate so
# search_result_export_c.cpp can stay in the unity batch. Also keep
# ChunkedSegmentSealedImpl.cpp (13.5k lines) on a dedicated core.
set_source_files_properties(
    retrieve_result_export_c.cpp
    ChunkedSegmentSealedImpl.cpp
    PROPERTIES SKIP_UNITY_BUILD_INCLUSION ON)
add_library(milvus_segcore OBJECT ${SOURCE_FILES})
target_link_libraries(milvus_segcore PUBLIC milvus_conan_deps)
