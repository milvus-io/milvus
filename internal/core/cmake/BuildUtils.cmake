# Define a function that check last file modification
function(Check_Last_Modify cache_check_lists_file_path working_dir last_modified_commit_id)
    if(EXISTS "${working_dir}")
        if(EXISTS "${cache_check_lists_file_path}")
            set(GIT_LOG_SKIP_NUM 0)
            set(_MATCH_ALL ON CACHE BOOL "Match all")
            set(_LOOP_STATUS ON CACHE BOOL "Whether out of loop")
            file(STRINGS ${cache_check_lists_file_path} CACHE_IGNORE_TXT)
            while(_LOOP_STATUS)
                foreach(_IGNORE_ENTRY ${CACHE_IGNORE_TXT})
                    if(NOT _IGNORE_ENTRY MATCHES "^[^#]+")
                        continue()
                    endif()

                    set(_MATCH_ALL OFF)
                    execute_process(COMMAND git log --no-merges -1 --skip=${GIT_LOG_SKIP_NUM} --name-status --pretty= WORKING_DIRECTORY ${working_dir} OUTPUT_VARIABLE CHANGE_FILES)
                    if(NOT CHANGE_FILES STREQUAL "")
                        string(REPLACE "\n" ";" _CHANGE_FILES ${CHANGE_FILES})
                        foreach(_FILE_ENTRY ${_CHANGE_FILES})
                            string(REGEX MATCH "[^ \t]+$" _FILE_NAME ${_FILE_ENTRY})
                            execute_process(COMMAND sh -c "echo ${_FILE_NAME} | grep ${_IGNORE_ENTRY}" RESULT_VARIABLE return_code)
                            if (return_code EQUAL 0)
                                execute_process(COMMAND git log --no-merges -1 --skip=${GIT_LOG_SKIP_NUM} --pretty=%H WORKING_DIRECTORY ${working_dir} OUTPUT_VARIABLE LAST_MODIFIED_COMMIT_ID)
                                set (${last_modified_commit_id} ${LAST_MODIFIED_COMMIT_ID} PARENT_SCOPE)
                                set(_LOOP_STATUS OFF)
                            endif()
                        endforeach()
                    else()
                        set(_LOOP_STATUS OFF)
                    endif()
                endforeach()

                if(_MATCH_ALL)
                    execute_process(COMMAND git log --no-merges -1 --skip=${GIT_LOG_SKIP_NUM} --pretty=%H WORKING_DIRECTORY ${working_dir} OUTPUT_VARIABLE LAST_MODIFIED_COMMIT_ID)
                    set (${last_modified_commit_id} ${LAST_MODIFIED_COMMIT_ID} PARENT_SCOPE)
                    set(_LOOP_STATUS OFF)
                endif()

                math(EXPR GIT_LOG_SKIP_NUM "${GIT_LOG_SKIP_NUM} + 1")
            endwhile(_LOOP_STATUS)
        else()
            execute_process(COMMAND git log --no-merges -1 --skip=${GIT_LOG_SKIP_NUM} --pretty=%H WORKING_DIRECTORY ${working_dir} OUTPUT_VARIABLE LAST_MODIFIED_COMMIT_ID)
            set (${last_modified_commit_id} ${LAST_MODIFIED_COMMIT_ID} PARENT_SCOPE)
        endif()
    else()
        message(FATAL_ERROR "The directory ${working_dir} does not exist")
    endif()
endfunction()

# Define a function that extracts a cached package
function(ExternalProject_Use_Cache project_name package_file install_path)
    message(STATUS "Will use cached package file: ${package_file}")

    ExternalProject_Add(${project_name}
        DOWNLOAD_COMMAND ${CMAKE_COMMAND} -E echo
            "No download step needed (using cached package)"
        CONFIGURE_COMMAND ${CMAKE_COMMAND} -E echo
            "No configure step needed (using cached package)"
        BUILD_COMMAND ${CMAKE_COMMAND} -E echo
            "No build step needed (using cached package)"
        INSTALL_COMMAND ${CMAKE_COMMAND} -E echo
            "No install step needed (using cached package)"
    )

    # We want our tar files to contain the Install/<package> prefix (not for any
    # very special reason, only for consistency and so that we can identify them
    # in the extraction logs) which means that we must extract them in the
    # binary (top-level build) directory to have them installed in the right
    # place for subsequent ExternalProjects to pick them up. It seems that the
    # only way to control the working directory is with Add_Step!
    ExternalProject_Add_Step(${project_name} extract
        ALWAYS 1
        COMMAND
            ${CMAKE_COMMAND} -E echo
            "Extracting ${package_file} to ${install_path}"
        COMMAND
            ${CMAKE_COMMAND} -E tar xzf ${package_file} ${install_path}
            WORKING_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR}
    )

    ExternalProject_Add_StepTargets(${project_name} extract)
endfunction()

# Define a function that to create a new cached package
function(ExternalProject_Create_Cache project_name package_file install_path cache_username cache_password cache_path)
    if(EXISTS ${package_file})
        message(STATUS "Removing existing package file: ${package_file}")
        file(REMOVE ${package_file})
    endif()

    string(REGEX REPLACE "(.+)/.+$" "\\1" package_dir ${package_file})
    if(NOT EXISTS ${package_dir})
        file(MAKE_DIRECTORY ${package_dir})
    endif()

    message(STATUS "Will create cached package file: ${package_file}")

    ExternalProject_Add_Step(${project_name} package
        DEPENDEES install
        BYPRODUCTS ${package_file}
        COMMAND ${CMAKE_COMMAND} -E echo "Updating cached package file: ${package_file}"
        COMMAND ${CMAKE_COMMAND} -E tar czvf ${package_file} ${install_path}
        COMMAND ${CMAKE_COMMAND} -E echo "Uploading package file ${package_file} to ${cache_path}"
        COMMAND curl -u${cache_username}:${cache_password} -T ${package_file} ${cache_path}
    )

    ExternalProject_Add_StepTargets(${project_name} package)
endfunction()

function(ADD_THIRDPARTY_LIB LIB_NAME)
    set(options)
    set(one_value_args SHARED_LIB STATIC_LIB)
    set(multi_value_args DEPS INCLUDE_DIRECTORIES)
    cmake_parse_arguments(ARG
            "${options}"
            "${one_value_args}"
            "${multi_value_args}"
            ${ARGN})
    if(ARG_UNPARSED_ARGUMENTS)
        message(SEND_ERROR "Error: unrecognized arguments: ${ARG_UNPARSED_ARGUMENTS}")
    endif()

    if(ARG_STATIC_LIB AND ARG_SHARED_LIB)
        if(NOT ARG_STATIC_LIB)
            message(FATAL_ERROR "No static or shared library provided for ${LIB_NAME}")
        endif()

        set(AUG_LIB_NAME "${LIB_NAME}_static")
        add_library(${AUG_LIB_NAME} STATIC IMPORTED)
        set_target_properties(${AUG_LIB_NAME}
                PROPERTIES IMPORTED_LOCATION "${ARG_STATIC_LIB}")
        if(ARG_DEPS)
            set_target_properties(${AUG_LIB_NAME}
                    PROPERTIES INTERFACE_LINK_LIBRARIES "${ARG_DEPS}")
        endif()
        message(STATUS "Added static library dependency ${AUG_LIB_NAME}: ${ARG_STATIC_LIB}")
        if(ARG_INCLUDE_DIRECTORIES)
            set_target_properties(${AUG_LIB_NAME}
                    PROPERTIES INTERFACE_INCLUDE_DIRECTORIES
                    "${ARG_INCLUDE_DIRECTORIES}")
        endif()

        set(AUG_LIB_NAME "${LIB_NAME}_shared")
        add_library(${AUG_LIB_NAME} SHARED IMPORTED)

        if(WIN32)
            # Mark the ".lib" location as part of a Windows DLL
            set_target_properties(${AUG_LIB_NAME}
                    PROPERTIES IMPORTED_IMPLIB "${ARG_SHARED_LIB}")
        else()
            set_target_properties(${AUG_LIB_NAME}
                    PROPERTIES IMPORTED_LOCATION "${ARG_SHARED_LIB}")
        endif()
        if(ARG_DEPS)
            set_target_properties(${AUG_LIB_NAME}
                    PROPERTIES INTERFACE_LINK_LIBRARIES "${ARG_DEPS}")
        endif()
        message(STATUS "Added shared library dependency ${AUG_LIB_NAME}: ${ARG_SHARED_LIB}")
        if(ARG_INCLUDE_DIRECTORIES)
            set_target_properties(${AUG_LIB_NAME}
                    PROPERTIES INTERFACE_INCLUDE_DIRECTORIES
                    "${ARG_INCLUDE_DIRECTORIES}")
        endif()
    elseif(ARG_STATIC_LIB)
        set(AUG_LIB_NAME "${LIB_NAME}_static")
        add_library(${AUG_LIB_NAME} STATIC IMPORTED)
        set_target_properties(${AUG_LIB_NAME}
                PROPERTIES IMPORTED_LOCATION "${ARG_STATIC_LIB}")
        if(ARG_DEPS)
            set_target_properties(${AUG_LIB_NAME}
                    PROPERTIES INTERFACE_LINK_LIBRARIES "${ARG_DEPS}")
        endif()
        message(STATUS "Added static library dependency ${AUG_LIB_NAME}: ${ARG_STATIC_LIB}")
        if(ARG_INCLUDE_DIRECTORIES)
            set_target_properties(${AUG_LIB_NAME}
                    PROPERTIES INTERFACE_INCLUDE_DIRECTORIES
                    "${ARG_INCLUDE_DIRECTORIES}")
        endif()
    elseif(ARG_SHARED_LIB)
        set(AUG_LIB_NAME "${LIB_NAME}_shared")
        add_library(${AUG_LIB_NAME} SHARED IMPORTED)

        if(WIN32)
            # Mark the ".lib" location as part of a Windows DLL
            set_target_properties(${AUG_LIB_NAME}
                    PROPERTIES IMPORTED_IMPLIB "${ARG_SHARED_LIB}")
        else()
            set_target_properties(${AUG_LIB_NAME}
                    PROPERTIES IMPORTED_LOCATION "${ARG_SHARED_LIB}")
        endif()
        message(STATUS "Added shared library dependency ${AUG_LIB_NAME}: ${ARG_SHARED_LIB}")
        if(ARG_DEPS)
            set_target_properties(${AUG_LIB_NAME}
                    PROPERTIES INTERFACE_LINK_LIBRARIES "${ARG_DEPS}")
        endif()
        if(ARG_INCLUDE_DIRECTORIES)
            set_target_properties(${AUG_LIB_NAME}
                    PROPERTIES INTERFACE_INCLUDE_DIRECTORIES
                    "${ARG_INCLUDE_DIRECTORIES}")
        endif()
    else()
        message(FATAL_ERROR "No static or shared library provided for ${LIB_NAME}")
    endif()
endfunction()

function(MILVUS_ADD_PKG_CONFIG MODULE)
    configure_file(${MODULE}.pc.in "${CMAKE_CURRENT_BINARY_DIR}/${MODULE}.pc" @ONLY)
    install(FILES "${CMAKE_CURRENT_BINARY_DIR}/${MODULE}.pc"
          DESTINATION "${CMAKE_INSTALL_LIBDIR}/pkgconfig/")
endfunction()

MACRO (import_mysql_inc)
    find_path (MYSQL_INCLUDE_DIR
        NAMES "mysql.h"
        PATH_SUFFIXES "mysql")

    if (${MYSQL_INCLUDE_DIR} STREQUAL "MYSQL_INCLUDE_DIR-NOTFOUND")
        message(FATAL_ERROR "Could not found MySQL include directory")
    else ()
        include_directories(${MYSQL_INCLUDE_DIR})
    endif ()
ENDMACRO (import_mysql_inc)

MACRO(using_ccache_if_defined MILVUS_USE_CCACHE)
    if (MILVUS_USE_CCACHE)
        find_program(CCACHE_FOUND ccache)
        if (CCACHE_FOUND)
            message(STATUS "Using ccache: ${CCACHE_FOUND}")
            set(_ccache_extra_env "CCACHE_COMMENTS=1")
            # Depend mode avoids a separate preprocessing pass on cache misses.
            execute_process(
                COMMAND "${CCACHE_FOUND}" --version
                OUTPUT_VARIABLE _ccache_ver_out
                OUTPUT_STRIP_TRAILING_WHITESPACE
                ERROR_QUIET)
            if (_ccache_ver_out MATCHES "ccache version ([4-9]|[1-9][0-9]+)\\.")
                list(APPEND _ccache_extra_env "CCACHE_DEPEND=1")
            endif()
            set(_ccache_launcher
                "${CMAKE_COMMAND};-E;env;${_ccache_extra_env};${CCACHE_FOUND}")
            set(CMAKE_C_COMPILER_LAUNCHER "${_ccache_launcher}")
            set(CMAKE_CXX_COMPILER_LAUNCHER "${_ccache_launcher}")

            # PCH caching needs relaxed checks for state captured in the PCH.
            # Keep those settings separate so only PCH-enabled targets use them.
            set(MILVUS_PCH_CXX_COMPILER_LAUNCHER
                "${CMAKE_COMMAND};-E;env;CCACHE_SLOPPINESS=pch_defines,time_macros,include_file_mtime,include_file_ctime;${_ccache_extra_env};${CCACHE_FOUND}")
            unset(_ccache_launcher)
            unset(_ccache_extra_env)
            unset(_ccache_ver_out)
        else()
            message(WARNING "ccache not found!")
        endif()
    endif ()
ENDMACRO(using_ccache_if_defined)

MACRO(clear_global_ccache_launchers)
    # Some vendored projects set these global properties while configuring.
    # Targets already retain their compiler launcher; links should never use ccache.
    set_property(GLOBAL PROPERTY RULE_LAUNCH_COMPILE "")
    set_property(GLOBAL PROPERTY RULE_LAUNCH_LINK "")
ENDMACRO(clear_global_ccache_launchers)

# Only choose a linker for ordinary single-config builds. A standalone probe
# cannot verify coverage, LTO or custom linker arguments on all real targets.
function(milvus_select_linker)
    # The nested project(core) in src can run these hooks after this probe and enable IPO.
    # The AWS audit also needs GNU ld's map entries for unused archives.
    if (MILVUS_AUDIT_AWS_RUNTIME OR CMAKE_PROJECT_TOP_LEVEL_INCLUDES OR
        CMAKE_PROJECT_INCLUDE OR CMAKE_PROJECT_INCLUDE_BEFORE OR
        CMAKE_PROJECT_core_INCLUDE OR CMAKE_PROJECT_core_INCLUDE_BEFORE)
        return()
    endif()

    # CMake generates dependency flags for the detected linker before this probe.
    foreach(lang C CXX)
        if (CMAKE_${lang}_LINK_DEPENDS_USE_LINKER OR
            (CMAKE_${lang}_COMPILER_LINKER_ID AND NOT CMAKE_${lang}_COMPILER_LINKER_ID STREQUAL "GNU"))
            return()
        endif()
    endforeach()

    # Inherited interface libraries can also carry linker and LTO requirements.
    get_directory_property(inherited_libraries LINK_LIBRARIES)
    get_directory_property(link_options LINK_OPTIONS)
    get_directory_property(compile_options COMPILE_OPTIONS)
    string(TOUPPER "${CMAKE_BUILD_TYPE}" config)
    if (NOT LINUX OR BUILD_SERVER_COVERAGE OR CMAKE_LINKER_TYPE OR CMAKE_CONFIGURATION_TYPES OR
        inherited_libraries OR link_options OR compile_options MATCHES "-flto|-fuse-ld=|--ld-path=|-B" OR
        CMAKE_INTERPROCEDURAL_OPTIMIZATION OR CMAKE_INTERPROCEDURAL_OPTIMIZATION_${config} OR
        CMAKE_C_COMPILER_ARG1 OR CMAKE_CXX_COMPILER_ARG1)
        return()
    endif()
    foreach(flags CMAKE_C_FLAGS CMAKE_CXX_FLAGS CMAKE_EXE_LINKER_FLAGS CMAKE_SHARED_LINKER_FLAGS)
        if ("${${flags}} ${${flags}_${config}}" MATCHES "-fuse-ld=|--ld-path=|-flto|-Wl,|-Xlinker|-B")
            return()
        endif()
    endforeach()

    include(CheckLinkerFlag)
    set(CMAKE_TRY_COMPILE_TARGET_TYPE EXECUTABLE)
    foreach(linker mold lld)
        # Probe the driver again on reconfigure in case the linker was removed.
        unset(MILVUS_LINKER_WORKS CACHE)
        check_linker_flag(CXX "-fuse-ld=${linker}" MILVUS_LINKER_WORKS)
        if (MILVUS_LINKER_WORKS)
            set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -fuse-ld=${linker}" PARENT_SCOPE)
            set(CMAKE_SHARED_LINKER_FLAGS "${CMAKE_SHARED_LINKER_FLAGS} -fuse-ld=${linker}" PARENT_SCOPE)
            message(STATUS "Auto-selected ${linker} linker for faster linking")
            return()
        endif()
    endforeach()
endfunction()

function(milvus_share_pch producer)
    # CMake defaults to PIC for object libraries and PIE for executables.
    get_target_property(consumer_type ${ARGV1} TYPE)
    if (consumer_type STREQUAL "EXECUTABLE")
        target_compile_options(${producer} PRIVATE ${CMAKE_CXX_COMPILE_OPTIONS_PIE})
    endif()
    set_property(TARGET ${producer} ${ARGN} PROPERTY MILVUS_SHARED_PCH ON)
    if (MILVUS_PCH_CXX_COMPILER_LAUNCHER)
        if (CMAKE_CXX_COMPILER_ID MATCHES "Clang")
            # Regenerating identical protobuf headers should not invalidate the PCH.
            target_compile_options(${producer} PRIVATE "SHELL:-Xclang -fno-pch-timestamp")
        endif()
        set_property(TARGET ${producer} ${ARGN} PROPERTY
            CXX_COMPILER_LAUNCHER "${MILVUS_PCH_CXX_COMPILER_LAUNCHER}")
    endif()
    foreach(target IN LISTS ARGN)
        target_precompile_headers(${target} REUSE_FROM ${producer})
        if (MILVUS_GCC_INCLUDES)
            # Files with their own SIMD flags or definitions still need the GCC 13 includes.
            get_target_property(source_dir ${target} SOURCE_DIR)
            get_target_property(sources ${target} SOURCES)
            foreach(source IN LISTS sources)
                get_filename_component(source "${source}" ABSOLUTE BASE_DIR "${source_dir}")
                get_source_file_property(skip "${source}" TARGET_DIRECTORY ${target} SKIP_PRECOMPILE_HEADERS)
                if (skip)
                    set_property(SOURCE "${source}" TARGET_DIRECTORY ${target} APPEND
                        PROPERTY COMPILE_OPTIONS ${MILVUS_GCC_INCLUDES})
                endif()
            endforeach()
        endif()
    endforeach()
endfunction()
