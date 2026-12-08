cmake_minimum_required(VERSION 3.24)
project(avocet VERSION 0.1.0 LANGUAGES CXX)
include(GNUInstallDirs)
option(AVOCET_INSTALL "Install the base SDK for independent backend consumers" OFF)

if(NOT TARGET milvus-common::milvus-common)
    find_package(milvus-common CONFIG REQUIRED)
endif()

add_library(avocet STATIC
    src/base/bitmap.cpp
    src/base/error.cpp
    src/base/key_encoding.cpp
    src/base/loading_memory.cpp
    src/base/numeric_range.cpp
    src/base/utf8.cpp
    src/build/build_workers.cpp
    src/build/byte_build_input.cpp
    src/build/byte_build_runs.cpp
    src/build/numeric_build_input.cpp
    src/dictionary/blocktree/block_tree_block.cpp
    src/dictionary/blocktree/block_tree_dictionary.cpp
    src/dictionary/blocktree/block_tree_directory.cpp
    src/dictionary/blocktree/block_tree_intersect.cpp
    src/dictionary/blocktree/block_tree_metadata.cpp
    src/dictionary/blocktree/block_tree_term_index.cpp
    src/dictionary/byte_dictionary_view.cpp
    src/dictionary/bytes/byte_block.cpp
    src/dictionary/bytes/byte_directory.cpp
    src/dictionary/bytes/byte_keys.cpp
    src/dictionary/bytes/prefix_byte_keys.cpp
    src/dictionary/fst/fst_dictionary.cpp
    src/dictionary/fst/fst_directory.cpp
    src/dictionary/fst/fst_map.cpp
    src/dictionary/inline/inline_byte_directory.cpp
    src/dictionary/inline/inline_numeric_directory.cpp
    src/dictionary/inline/inline_numeric_terms.cpp
    src/dictionary/matching/fuzzy_matcher.cpp
    src/dictionary/matching/levenshtein_automaton.cpp
    src/dictionary/matching/like_matcher.cpp
    src/dictionary/matching/literal_matcher.cpp
    src/dictionary/matching/regex_matcher.cpp
    src/dictionary/numeric/directory_format.cpp
    src/engine/backend_builder.cpp
    src/engine/block_tree_component.cpp
    src/engine/built/byte_dictionary.cpp
    src/engine/built/int64_dictionary.cpp
    src/engine/built/numeric_block_tree_dictionary.cpp
    src/engine/byte_index_components.cpp
    src/engine/byte_query.cpp
    src/engine/byte_query_bindings.cpp
    src/engine/engine_footer.cpp
    src/engine/index_header.cpp
    src/engine/index_inspection.cpp
    src/engine/int64_query.cpp
    src/engine/inverted_builder.cpp
    src/engine/legacy_builder.cpp
    src/engine/inverted_index.cpp
    src/engine/resident_backend.cpp
    src/engine/legacy/numeric_block_tree_view.cpp
    src/engine/numeric_index_components.cpp
    src/engine/resident_sorted_index.cpp
    src/engine/resident_inline_index.cpp
    src/engine/resident_numeric_index.cpp
    src/engine/resident_byte_index.cpp
    src/position/cached_positions.cpp
    src/position/document_positions.cpp
    src/position/position_codec.cpp
    src/position/position_deltas.cpp
    src/position/position_list.cpp
    src/position/position_reads.cpp
    src/position/shared_positions.cpp
    src/posting/cached_posting_cursor.cpp
    src/posting/posting.cpp
    src/posting/posting_codec.cpp
    src/posting/posting_descriptors.cpp
    src/posting/posting_list.cpp
    src/posting/posting_reads.cpp
    src/query/and_query.cpp
    src/query/cached_postings.cpp
    src/query/conjunction_bitmap.cpp
    src/query/match_counter.cpp
    src/query/phrase_matcher.cpp
    src/query/phrase_query.cpp
    src/storage/build_payload.cpp
    src/storage/cached_storage.cpp
    src/storage/entry_reader.cpp
    src/storage/mapped_backing.cpp
    src/storage/read_plan.cpp
)
add_library(avocet::avocet ALIAS avocet)

if(NOT TARGET re2::re2)
    find_package(re2 CONFIG REQUIRED)
endif()
target_link_libraries(avocet PRIVATE re2::re2)
target_compile_features(avocet PUBLIC cxx_std_20)
target_include_directories(avocet PUBLIC
    "$<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>"
    "$<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>"
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/src")
target_link_libraries(avocet PUBLIC
    milvus-common::milvus-common)
# The current Folly Conan target omits its Linux AIO system dependency.
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    find_library(AVOCET_AIO_LIBRARY NAMES aio REQUIRED)
    target_link_libraries(avocet PUBLIC
        "$<BUILD_INTERFACE:${AVOCET_AIO_LIBRARY}>"
        "$<INSTALL_INTERFACE:avocet::aio>")
endif()

if(AVOCET_INSTALL)
    include(CMakePackageConfigHelpers)
    set(AVOCET_PACKAGE_DIR "${CMAKE_INSTALL_LIBDIR}/cmake/avocet")
    install(TARGETS avocet EXPORT avocetTargets
        ARCHIVE DESTINATION "${CMAKE_INSTALL_LIBDIR}")
    install(DIRECTORY include/avocet DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}"
        PATTERN "inverted_build.h" EXCLUDE)
    install(EXPORT avocetTargets NAMESPACE avocet::
        DESTINATION "${AVOCET_PACKAGE_DIR}")
    configure_package_config_file(cmake/avocetConfig.cmake.in
        "${CMAKE_CURRENT_BINARY_DIR}/avocetConfig.cmake"
        INSTALL_DESTINATION "${AVOCET_PACKAGE_DIR}")
    write_basic_package_version_file(
        "${CMAKE_CURRENT_BINARY_DIR}/avocetConfigVersion.cmake"
        VERSION "${PROJECT_VERSION}" COMPATIBILITY ExactVersion)
    install(FILES "${CMAKE_CURRENT_BINARY_DIR}/avocetConfig.cmake"
                  "${CMAKE_CURRENT_BINARY_DIR}/avocetConfigVersion.cmake"
        DESTINATION "${AVOCET_PACKAGE_DIR}")
endif()

set(AVOCET_TESTS_DEFAULT ${PROJECT_IS_TOP_LEVEL})
if(MILVUS_BUILD_TESTS)
    set(AVOCET_TESTS_DEFAULT ON)
endif()
option(AVOCET_BUILD_TESTS "Build Avocet tests" ${AVOCET_TESTS_DEFAULT})
if(AVOCET_BUILD_TESTS)
    enable_testing()
    # Reuse the GoogleTest package from Milvus's Conan configuration.
    if(NOT TARGET GTest::gtest_main)
        find_package(GTest CONFIG REQUIRED)
    endif()
    find_package(Python3 COMPONENTS Interpreter QUIET)
    if(Python3_Interpreter_FOUND)
        add_test(NAME avocet_module_dependencies
            COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/tools/check_module_dependencies.py")
        add_test(NAME avocet_module_dependencies_test
            COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/tests/architecture/module_dependencies_test.py")
    endif()
    add_executable(avocet_index_header_test tests/engine/index_header_test.cpp)
    target_link_libraries(avocet_index_header_test PRIVATE avocet GTest::gtest_main)
    add_test(NAME avocet_index_header_test COMMAND avocet_index_header_test)
    add_executable(avocet_posting_extension_test tests/posting/posting_extension_test.cpp)
    target_link_libraries(avocet_posting_extension_test PRIVATE avocet GTest::gtest_main)
    add_test(NAME avocet_posting_extension_test COMMAND avocet_posting_extension_test)
    add_executable(avocet_position_extension_test tests/position/position_extension_test.cpp)
    target_link_libraries(avocet_position_extension_test PRIVATE avocet GTest::gtest_main)
    add_test(NAME avocet_position_extension_test COMMAND avocet_position_extension_test)
    add_executable(avocet_dictionary_extension_test tests/dictionary/dictionary_extension_test.cpp)
    target_link_libraries(avocet_dictionary_extension_test PRIVATE avocet GTest::gtest_main)
    add_test(NAME avocet_dictionary_extension_test COMMAND avocet_dictionary_extension_test)
    add_executable(avocet_build_extension_test tests/build/build_extension_test.cpp)
    target_link_libraries(avocet_build_extension_test PRIVATE avocet GTest::gtest_main)
    add_test(NAME avocet_build_extension_test COMMAND avocet_build_extension_test)
    add_executable(avocet_fst_builder_extension_test tests/build/fst_builder_extension_test.cpp)
    target_link_libraries(avocet_fst_builder_extension_test PRIVATE avocet GTest::gtest_main)
    add_test(NAME avocet_fst_builder_extension_test COMMAND avocet_fst_builder_extension_test)
    add_executable(avocet_storage_extension_test tests/storage/storage_extension_test.cpp)
    target_link_libraries(avocet_storage_extension_test PRIVATE avocet GTest::gtest_main)
    add_test(NAME avocet_storage_extension_test COMMAND avocet_storage_extension_test)
    add_executable(avocet_query_extension_test tests/query/query_extension_test.cpp)
    target_link_libraries(avocet_query_extension_test PRIVATE avocet GTest::gtest_main)
    add_test(NAME avocet_query_extension_test COMMAND avocet_query_extension_test)
    add_executable(avocet_phrase_extension_test tests/query/phrase_extension_test.cpp)
    target_link_libraries(avocet_phrase_extension_test PRIVATE avocet GTest::gtest_main)
    add_test(NAME avocet_phrase_extension_test COMMAND avocet_phrase_extension_test)
    add_executable(avocet_numeric_query_extension_test tests/query/numeric_query_extension_test.cpp)
    target_link_libraries(avocet_numeric_query_extension_test PRIVATE avocet GTest::gtest_main)
    add_test(NAME avocet_numeric_query_extension_test COMMAND avocet_numeric_query_extension_test)
    add_executable(avocet_component_writer_extension_test tests/storage/component_writer_extension_test.cpp)
    target_link_libraries(avocet_component_writer_extension_test PRIVATE avocet GTest::gtest_main)
    add_test(NAME avocet_component_writer_extension_test COMMAND avocet_component_writer_extension_test)
    add_executable(avocet_composed_backend_test
        tests/engine/composed_backend_test.cpp examples/composed_backend.cpp)
    target_include_directories(avocet_composed_backend_test PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/examples")
    target_link_libraries(avocet_composed_backend_test PRIVATE avocet GTest::gtest_main)
    add_test(NAME avocet_composed_backend_test COMMAND avocet_composed_backend_test)

    add_executable(avocet_build_input_extension_test tests/build/build_input_extension_test.cpp)
    target_link_libraries(avocet_build_input_extension_test PRIVATE avocet GTest::gtest_main)
    add_test(NAME avocet_build_input_extension_test COMMAND avocet_build_input_extension_test)
    add_executable(avocet_build_runs_extension_test tests/build/build_runs_extension_test.cpp)
    target_link_libraries(avocet_build_runs_extension_test PRIVATE avocet GTest::gtest_main)
    add_test(NAME avocet_build_runs_extension_test COMMAND avocet_build_runs_extension_test)
    add_executable(avocet_query_dispatch_test tests/query/query_dispatch_test.cpp)
    target_link_libraries(avocet_query_dispatch_test PRIVATE avocet GTest::gtest_main)
    add_test(NAME avocet_query_dispatch_test COMMAND avocet_query_dispatch_test)
    add_executable(avocet_byte_query_source_test tests/engine/byte_query_source_test.cpp)
    target_link_libraries(avocet_byte_query_source_test PRIVATE avocet GTest::gtest_main)
    add_test(NAME avocet_byte_query_source_test COMMAND avocet_byte_query_source_test)
    add_executable(avocet_builtin_components_extension_test tests/engine/builtin_components_extension_test.cpp)
    target_link_libraries(avocet_builtin_components_extension_test PRIVATE avocet GTest::gtest_main)
    add_test(NAME avocet_builtin_components_extension_test COMMAND avocet_builtin_components_extension_test)
    add_executable(avocet_builtin_builder_compat_test tests/build/builtin_builder_compat_test.cpp)
    target_link_libraries(avocet_builtin_builder_compat_test PRIVATE avocet GTest::gtest_main)
    add_test(NAME avocet_builtin_builder_compat_test COMMAND avocet_builtin_builder_compat_test)
    # These tests use only the facade/shared components, without the legacy API.
    foreach(component IN ITEMS missing_backend int64_query)
        add_executable(avocet_${component}_test tests/engine/${component}_test.cpp)
        target_include_directories(avocet_${component}_test PRIVATE
            "${CMAKE_CURRENT_SOURCE_DIR}/src" "${CMAKE_CURRENT_SOURCE_DIR}/tests")
        target_link_libraries(avocet_${component}_test PRIVATE avocet GTest::gtest_main)
        add_test(NAME avocet_${component}_test COMMAND avocet_${component}_test)
    endforeach()
endif()
