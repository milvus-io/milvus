# Copyright 2026 Zilliz
# SPDX-License-Identifier: Apache-2.0

# Check direct includes in shared code, including files added after configuration.
get_filename_component(root "${CMAKE_CURRENT_LIST_DIR}/.." ABSOLUTE)
file(GLOB_RECURSE sources RELATIVE "${root}"
    "${root}/include/avocet/*.h" "${root}/include/internal/avocet/*.h" "${root}/src/*.h" "${root}/src/*.cpp")
foreach(source IN LISTS sources)
    if(source MATCHES "/inverted/" OR source STREQUAL "include/avocet/inverted_index.h")
        continue()
    endif()
    file(STRINGS "${root}/${source}" includes REGEX "^[ \t]*#[ \t]*include[ \t]*[<\"]")
    foreach(line IN LISTS includes)
        string(REGEX REPLACE "^[^<\"]*[<\"]([^>\"]+)[>\"].*" "\\1" header "${line}")
        if(header MATCHES "(^|/)inverted(/|_index[.]h$)" OR
           header MATCHES "(^|/)avocet/query[.]h$" OR
           (source MATCHES "^include/avocet/" AND header MATCHES "^(\\./)?query[.]h$"))
            message(FATAL_ERROR "Shared code in ${source} includes ${header}")
        endif()
        if(source MATCHES "/storage/" AND header MATCHES "(^|/)component[.]h$")
            message(FATAL_ERROR "Storage code in ${source} includes ${header}")
        endif()
    endforeach()
endforeach()
