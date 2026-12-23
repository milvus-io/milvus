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
    src/component.cpp
    src/file_key.cpp
    src/inverted/arrow_input.cpp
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
    add_subdirectory(tests)
endif()
