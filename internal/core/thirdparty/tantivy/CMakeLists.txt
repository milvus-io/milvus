set(TANTIVY_FEATURES_LIST "" CACHE STRING "List of Cargo features to enable")
option(TANTIVY_ANALYZER_REMOTE_TLS "Enable Lindera HTTPS dictionary fetch and gRPC tokenizer TLS" ON)
option(MILVUS_FIPS_ENABLED "Build Milvus with FIPS enabled" OFF)

if (MILVUS_FIPS_ENABLED)
    set(TANTIVY_ANALYZER_REMOTE_TLS OFF)
    # Cargo accepts comma/space-separated and package-qualified features.
    string(REGEX REPLACE "[,; ]+" ";" TANTIVY_FEATURES_LIST "${TANTIVY_FEATURES_LIST}")
    list(FILTER TANTIVY_FEATURES_LIST EXCLUDE REGEX "^(tantivy-binding/)?(default|analyzer-remote-tls)$")
    list(APPEND TANTIVY_FEATURES_LIST analyzer-offline)
endif ()
string(REPLACE ";" "," TANTIVY_FEATURES "${TANTIVY_FEATURES_LIST}")

if (CMAKE_BUILD_TYPE STREQUAL "Debug")
    set(CARGO_CMD cargo +1.89 build --locked --verbose)
    set(TARGET_DIR "debug")
else ()
    set(CARGO_CMD cargo +1.89 build --release --locked --verbose)
    set(TARGET_DIR "release")
endif ()

if (NOT TANTIVY_ANALYZER_REMOTE_TLS)
    set(CARGO_CMD ${CARGO_CMD} --no-default-features)
endif ()

if (TANTIVY_FEATURES)
    set(CARGO_CMD ${CARGO_CMD} --features ${TANTIVY_FEATURES})
endif ()
message("Cargo command: ${CARGO_CMD}")
message(STATUS "TANTIVY_ANALYZER_REMOTE_TLS=${TANTIVY_ANALYZER_REMOTE_TLS}")

set(TOKENIZER_PROTO ${CMAKE_BINARY_DIR}/thirdparty/milvus-proto/proto/tokenizer.proto)

set(TANTIVY_LIB_DIR "${CMAKE_INSTALL_PREFIX}/lib")
set(TANTIVY_INCLUDE_DIR "${CMAKE_INSTALL_PREFIX}/include")
set(TANTIVY_NAME "libtantivy_binding${CMAKE_STATIC_LIBRARY_SUFFIX}")

set(TANTIVY_CARGO_TARGET_DIR "$ENV{CARGO_TARGET_DIR}")
if (MILVUS_CARGO_TARGET_ROOT)
    set(TANTIVY_CARGO_TARGET_DIR "${MILVUS_CARGO_TARGET_ROOT}/tantivy")
elseif (NOT TANTIVY_CARGO_TARGET_DIR)
    set(TANTIVY_CARGO_TARGET_DIR "${CMAKE_CURRENT_BINARY_DIR}")
endif ()
set(LIB_FILE "${TANTIVY_CARGO_TARGET_DIR}/${TARGET_DIR}/${TANTIVY_NAME}")
set(LIB_HEADER_FOLDER "${CMAKE_CURRENT_SOURCE_DIR}/tantivy-binding/include")
set(GREP_HEADER "${CMAKE_CURRENT_SOURCE_DIR}/../grep/include/milvus_grep.h")

# In fact, cargo was already installed on our builder environment.
# Below settings are used to suit for first local development.
set(HOME_VAR $ENV{HOME})
set(PATH_VAR $ENV{PATH})
set(ENV{PATH} ${HOME_VAR}/.cargo/bin:${PATH_VAR})
message($ENV{PATH})

# Always invoke Cargo and let its fingerprinting decide whether Rust code needs
# to be rebuilt.  Treating the static library as an OUTPUT without declaring
# every Rust input can otherwise leave a stale library after source changes.
add_custom_target(tantivy_build
        COMMENT "Compiling tantivy binding"
        COMMAND ${CMAKE_COMMAND} -E env
                "PATH=${HOME_VAR}/.cargo/bin:${PATH_VAR}"
                "TOKENIZER_PROTO=${TOKENIZER_PROTO}"
                "CARGO_TARGET_DIR=${TANTIVY_CARGO_TARGET_DIR}"
                ${CARGO_CMD}
        WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}/tantivy-binding
        BYPRODUCTS ${LIB_FILE} ${GREP_HEADER}
        VERBATIM
)

# Only C++ targets link the static library, so keep the linked copy in the
# build tree instead of ${TANTIVY_LIB_DIR}. That directory is the libdir of the
# pkg-config files cgo uses, and since Go 1.26.11 cgo rejects any library under
# it that carries LLVM bitcode (.llvmbc on ELF, __LLVM on Mach-O), which this
# Rust static library does.
set(LINKED_LIB_FILE "${CMAKE_CURRENT_BINARY_DIR}/${TANTIVY_NAME}")
# Earlier builds installed the library into ${TANTIVY_LIB_DIR}; remove it.
set(LEGACY_INSTALLED_LIB_FILE "${TANTIVY_LIB_DIR}/${TANTIVY_NAME}")

# Install tantivy headers to output directory. copy_if_different keeps
# downstream C++ targets fresh when Cargo has no work to do.
add_custom_target(install_tantivy_target
        COMMENT "Installing tantivy binding"
        COMMAND ${CMAKE_COMMAND} -E make_directory ${TANTIVY_INCLUDE_DIR}
        COMMAND ${CMAKE_COMMAND} -E rm -f ${LEGACY_INSTALLED_LIB_FILE}
        COMMAND ${CMAKE_COMMAND} -E copy_if_different ${LIB_FILE} ${LINKED_LIB_FILE}
        COMMAND ${CMAKE_COMMAND} -E copy_if_different ${LIB_HEADER_FOLDER}/tantivy-binding.h ${TANTIVY_INCLUDE_DIR}/
        COMMAND ${CMAKE_COMMAND} -E copy_if_different ${GREP_HEADER} ${TANTIVY_INCLUDE_DIR}/
        COMMAND ${CMAKE_COMMAND} -E copy_if_different ${CMAKE_CURRENT_SOURCE_DIR}/tantivy-wrapper.h ${TANTIVY_INCLUDE_DIR}/
        COMMAND ${CMAKE_COMMAND} -E copy_if_different ${CMAKE_CURRENT_SOURCE_DIR}/rust-binding.h ${TANTIVY_INCLUDE_DIR}/
        COMMAND ${CMAKE_COMMAND} -E copy_if_different ${CMAKE_CURRENT_SOURCE_DIR}/rust-array.h ${TANTIVY_INCLUDE_DIR}/
        COMMAND ${CMAKE_COMMAND} -E copy_if_different ${CMAKE_CURRENT_SOURCE_DIR}/rust-hashmap.h ${TANTIVY_INCLUDE_DIR}/
        COMMAND ${CMAKE_COMMAND} -E copy_if_different ${CMAKE_CURRENT_SOURCE_DIR}/tokenizer.h ${TANTIVY_INCLUDE_DIR}/
        COMMAND ${CMAKE_COMMAND} -E copy_if_different ${CMAKE_CURRENT_SOURCE_DIR}/token-stream.h ${TANTIVY_INCLUDE_DIR}/
        COMMAND ${CMAKE_COMMAND} -E copy_if_different ${CMAKE_CURRENT_SOURCE_DIR}/phrase_match.h ${TANTIVY_INCLUDE_DIR}/
        COMMAND ${CMAKE_COMMAND} -E copy_if_different ${CMAKE_CURRENT_SOURCE_DIR}/time_recorder.h ${TANTIVY_INCLUDE_DIR}/
        DEPENDS tantivy_build
        BYPRODUCTS ${LINKED_LIB_FILE} ${TANTIVY_INCLUDE_DIR}/milvus_grep.h
        VERBATIM
)

add_library(tantivy_binding STATIC IMPORTED)
add_dependencies(tantivy_binding
        install_tantivy_target
        )

set_target_properties(tantivy_binding
        PROPERTIES
        IMPORTED_GLOBAL TRUE
        IMPORTED_LOCATION "${LINKED_LIB_FILE}"
        INTERFACE_INCLUDE_DIRECTORIES "${CMAKE_INSTALL_PREFIX}/include")

# TODO: move these below tests to ut.

option(BUILD_TANTIVY_WITH_UT "compile tantivy with ut" OFF)

if (BUILD_TANTIVY_WITH_UT)
    message(STATUS "compile tantivy with ut")

    add_executable(test_tantivy test.cpp)
    target_link_libraries(test_tantivy
            tantivy_binding
            boost_filesystem
            dl
            )

    add_executable(bench_tantivy bench.cpp)
    target_link_libraries(bench_tantivy
            tantivy_binding
            boost_filesystem
            dl
            )

    add_executable(ffi_demo ffi_demo.cpp)
    target_link_libraries(ffi_demo
            tantivy_binding
            dl
            )

    add_executable(tokenizer_demo tokenizer_demo.cpp)
    target_link_libraries(tokenizer_demo
            tantivy_binding
            dl
            )

    add_executable(text_demo text_demo.cpp)
    target_link_libraries(text_demo
            tantivy_binding
            dl
        )

    add_executable(jieba_demo jieba_demo.cpp)
    target_link_libraries(jieba_demo
            tantivy_binding
            dl
        )
else ()
endif ()
        
set( TANTIVY_INCLUDE_DIR ${LIB_HEADER_FOLDER};${CMAKE_CURRENT_SOURCE_DIR} CACHE INTERNAL "Path to tantivy include directory" )
