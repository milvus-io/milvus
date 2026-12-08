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
    src/searcher.cpp
    src/validity.cpp
    src/inverted/inverted_index.cpp
    src/inverted/row_validity.cpp)
add_library(avocet::avocet ALIAS avocet)

# Backend authors opt into the component headers. Applications only need avocet.
add_library(avocet_extensions INTERFACE)
add_library(avocet::extensions ALIAS avocet_extensions)
target_link_libraries(avocet_extensions INTERFACE avocet)
target_include_directories(avocet_extensions INTERFACE
    "$<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/extensions/include>")

target_link_libraries(avocet PRIVATE OpenSSL::Crypto)
target_compile_features(avocet PUBLIC cxx_std_20)
target_include_directories(avocet PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/include"
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/src" "${CMAKE_CURRENT_SOURCE_DIR}/extensions/include")
target_link_libraries(avocet PUBLIC milvus-common::milvus-common Arrow::arrow_static)

# The current Folly package leaves its Linux libaio symbols unresolved.
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    find_library(AVOCET_AIO_LIBRARY NAMES aio REQUIRED)
    target_link_libraries(avocet PUBLIC "${AVOCET_AIO_LIBRARY}")
endif()

option(AVOCET_BUILD_TESTS "Build Avocet tests" OFF)
if(AVOCET_BUILD_TESTS)
    enable_testing()
    find_package(GTest CONFIG REQUIRED)

    add_executable(avocet_facade_contract_test tests/inverted/facade_contract_test.cpp)
    target_link_libraries(avocet_facade_contract_test PRIVATE avocet::extensions GTest::gtest_main)
    add_test(NAME avocet_facade_contract_test COMMAND avocet_facade_contract_test)
    # Bound the regression test for reentrant backend destruction.
    set_tests_properties(avocet_facade_contract_test PROPERTIES TIMEOUT 60)

    add_executable(avocet_result_test tests/result_test.cpp)
    target_link_libraries(avocet_result_test PRIVATE avocet GTest::gtest_main)
    add_test(NAME avocet_result_test COMMAND avocet_result_test)
endif()
