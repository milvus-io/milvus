# Copyright 2026 Zilliz
# SPDX-License-Identifier: Apache-2.0

find_package(GTest CONFIG REQUIRED)

# SDK tests see the same headers and archive as applications.
add_executable(avocet_sdk_test
    index_contract_test.cpp
    metadata_test.cpp
    result_test.cpp)
target_link_libraries(avocet_sdk_test PRIVATE avocet::avocet GTest::gtest_main)
add_test(NAME avocet_sdk_test COMMAND avocet_sdk_test)

add_test(NAME avocet_module_dependencies
    COMMAND "${CMAKE_COMMAND}" -P "${CMAKE_CURRENT_SOURCE_DIR}/check_dependencies.cmake")

if(UNIX AND CMAKE_NM)
    add_test(NAME avocet_registration_boundary
        COMMAND "${CMAKE_COMMAND}" "-DNM=${CMAKE_NM}" "-DARCHIVE=$<TARGET_FILE:avocet>"
            -P "${CMAKE_CURRENT_SOURCE_DIR}/check_registration.cmake")
endif()

# Backend registration is linked only into the internal tests.
add_executable(avocet_internal_test
    internal/arrow_input_test.cpp
    internal/component_sink_test.cpp
    internal/loading_test.cpp
    internal/validity_test.cpp
    internal/write_bytes_test.cpp
    inverted/arrow_input_test.cpp
    inverted/backend_test.cpp
    inverted/index_test.cpp
    inverted/metadata_test.cpp
    inverted/searcher_test.cpp
    inverted/validity_test.cpp
    inverted/writer_test.cpp
    "${PROJECT_SOURCE_DIR}/src/inverted/backend_registration.cpp")
target_include_directories(avocet_internal_test PRIVATE
    "${PROJECT_SOURCE_DIR}/src"
    "${PROJECT_SOURCE_DIR}/include/internal")
target_link_libraries(avocet_internal_test PRIVATE avocet::avocet GTest::gtest_main)
add_test(NAME avocet_internal_test COMMAND avocet_internal_test)
# Bound the regression test for reentrant backend destruction.
set_tests_properties(avocet_internal_test PROPERTIES TIMEOUT 60)

# Substitute only the reader. Both public write overloads keep their stubs.
add_executable(avocet_directory_test
    inverted/directory_test.cpp
    "${PROJECT_SOURCE_DIR}/src/inverted/backend_registration.cpp")
target_include_directories(avocet_directory_test PRIVATE
    "${PROJECT_SOURCE_DIR}/src"
    "${PROJECT_SOURCE_DIR}/include/internal")
target_link_libraries(avocet_directory_test PRIVATE avocet_objects GTest::gtest_main)
add_test(NAME avocet_directory_test COMMAND avocet_directory_test)
