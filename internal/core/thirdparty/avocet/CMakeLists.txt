cmake_minimum_required(VERSION 3.24)
project(avocet VERSION 0.1.0 LANGUAGES CXX)

if(NOT TARGET milvus-common::milvus-common)
    find_package(milvus-common CONFIG REQUIRED)
endif()

if(NOT TARGET Arrow::arrow_static)
    find_package(Arrow CONFIG REQUIRED)
endif()

if(NOT TARGET OpenSSL::Crypto)
    find_package(OpenSSL REQUIRED COMPONENTS Crypto)
endif()
add_library(avocet STATIC
    src/file_key.cpp
    src/inverted/index_file.cpp
    src/status.cpp
    src/inverted/searcher.cpp
    src/validity.cpp
    src/inverted/inverted_index.cpp)
add_library(avocet::avocet ALIAS avocet)

target_link_libraries(avocet PRIVATE OpenSSL::Crypto)
target_compile_features(avocet PUBLIC cxx_std_20)
target_include_directories(avocet PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/include"
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/src" "${CMAKE_CURRENT_SOURCE_DIR}/include/internal")
target_link_libraries(avocet PUBLIC milvus-common::milvus-common Arrow::arrow_static)

# The current Folly package leaves its Linux libaio symbols unresolved.
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    find_library(AVOCET_AIO_LIBRARY NAMES aio REQUIRED)
    target_link_libraries(avocet PUBLIC "${AVOCET_AIO_LIBRARY}")
endif()

option(AVOCET_BUILD_TESTS "Build Avocet tests" OFF)
if(AVOCET_BUILD_TESTS)
    enable_testing()
    if(UNIX AND CMAKE_NM)
        add_test(NAME avocet_registration_boundary
            COMMAND "${CMAKE_COMMAND}" "-DNM=${CMAKE_NM}" "-DARCHIVE=$<TARGET_FILE:avocet>"
                -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/check_registration.cmake")
    endif()
    find_package(GTest CONFIG REQUIRED)

    # Only the recording backend needs registration in this framework build.
    add_executable(avocet_internal_test
        tests/component_writer_test.cpp
        tests/inverted/arrow_input_test.cpp
        tests/inverted/backend_test.cpp
        tests/inverted/index_test.cpp
        tests/inverted/validity_test.cpp
        tests/inverted/metadata_test.cpp
        tests/inverted/writer_test.cpp
        src/inverted/backend_registration.cpp)
    target_include_directories(avocet_internal_test PRIVATE
        "${CMAKE_CURRENT_SOURCE_DIR}/src" "${CMAKE_CURRENT_SOURCE_DIR}/include/internal")
    target_link_libraries(avocet_internal_test PRIVATE avocet::avocet GTest::gtest_main)
    add_test(NAME avocet_internal_test COMMAND avocet_internal_test)
    # Bound the regression test for reentrant backend destruction.
    set_tests_properties(avocet_internal_test PROPERTIES TIMEOUT 60)

    # Compile application tests with the same headers and archive as SDK users.
    add_executable(avocet_sdk_test
        tests/index_test.cpp
        tests/result_test.cpp
        tests/inverted/searcher_test.cpp)
    target_link_libraries(avocet_sdk_test PRIVATE avocet::avocet GTest::gtest_main)
    add_test(NAME avocet_sdk_test COMMAND avocet_sdk_test)
endif()
