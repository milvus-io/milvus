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
# Reuse the framework with a recording file codec in the directory tests.
add_library(avocet_objects OBJECT
    src/arrow_input.cpp
    src/component.cpp
    src/file_key.cpp
    src/metadata.cpp
    src/index.cpp
    src/status.cpp
    src/inverted/searcher.cpp
    src/inverted/writer.cpp
    src/validity.cpp
    src/inverted/inverted_index.cpp)
add_library(avocet STATIC src/inverted/index_file.cpp)
add_library(avocet::avocet ALIAS avocet)
target_link_libraries(avocet PUBLIC avocet_objects)
target_include_directories(avocet PRIVATE src include/internal)

target_link_libraries(avocet_objects PRIVATE OpenSSL::Crypto)
target_compile_features(avocet_objects PUBLIC cxx_std_20)

# Export only the SDK. The source include root also contains internal/avocet.
set(avocet_sdk "${CMAKE_CURRENT_BINARY_DIR}/sdk")
file(GLOB public_headers CONFIGURE_DEPENDS RELATIVE "${CMAKE_CURRENT_SOURCE_DIR}/include"
    "${CMAKE_CURRENT_SOURCE_DIR}/include/avocet/*.h")
foreach(header IN LISTS public_headers)
    configure_file("include/${header}" "${avocet_sdk}/${header}" COPYONLY)
endforeach()
file(GLOB staged_headers RELATIVE "${avocet_sdk}" "${avocet_sdk}/avocet/*.h")
foreach(header IN LISTS staged_headers)
    if(NOT header IN_LIST public_headers)
        file(REMOVE "${avocet_sdk}/${header}")
    endif()
endforeach()
target_include_directories(avocet_objects PUBLIC "${avocet_sdk}"
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/src" "${CMAKE_CURRENT_SOURCE_DIR}/include/internal")
target_link_libraries(avocet_objects PUBLIC milvus-common::milvus-common Arrow::arrow_static)

# The current Folly package leaves its Linux libaio symbols unresolved.
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    find_library(AVOCET_AIO_LIBRARY NAMES aio REQUIRED)
    target_link_libraries(avocet_objects PUBLIC "${AVOCET_AIO_LIBRARY}")
endif()

option(AVOCET_BUILD_TESTS "Build Avocet tests" OFF)
if(AVOCET_BUILD_TESTS)
    enable_testing()
    add_subdirectory(tests)
endif()
