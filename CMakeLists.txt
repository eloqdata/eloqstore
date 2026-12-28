cmake_minimum_required(VERSION 3.20)
project(eloqkvstore)

include(CheckCXXSourceCompiles)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

# Coverage option
option(WITH_COVERAGE "Enable code coverage" OFF)
if (WITH_COVERAGE)
    message(STATUS "Building with coverage flags")
    add_compile_options(-O0 -g --coverage)
    add_link_options(--coverage)
endif ()

option(WITH_ASAN "build with ASAN" OFF)
if (WITH_ASAN)
    message(STATUS "build eloqstore with ASAN: ${WITH_ASAN}")

    add_compile_definitions(BOOST_USE_ASAN)
    add_compile_definitions(BOOST_USE_UCONTEXT)

    add_compile_options(-fsanitize=address -fno-omit-frame-pointer)
    add_link_options(-fsanitize=address)

    find_library(Boost_CONTEXT_ASAN_LIBRARY
            NAMES boost_context-asan
    )

    if (NOT Boost_CONTEXT_ASAN_LIBRARY)
        message(FATAL_ERROR
                "libboost_context-asan not found in system library paths")
    endif ()

    set(BOOST_CONTEXT_TARGET ${Boost_CONTEXT_ASAN_LIBRARY})

else ()
    find_library(Boost_CONTEXT_LIBRARY NAMES boost_context)

    set(BOOST_CONTEXT_TARGET ${Boost_CONTEXT_LIBRARY})
endif ()
message("BOOST_CONTEXT_TARGET: ${BOOST_CONTEXT_TARGET}")

option(ELOQ_MODULE_ENABLED "Enable EloqModule" OFF)
message("ELOQ_MODULE_ENABLED: " ${ELOQ_MODULE_ENABLED})
if (ELOQ_MODULE_ENABLED)
    add_compile_definitions(ELOQ_MODULE_ENABLED)
endif ()


find_package(Threads REQUIRED)
find_package(PkgConfig REQUIRED)
pkg_check_modules(LIBZMQ REQUIRED libzmq)


find_package(jsoncpp REQUIRED)
find_package(CURL REQUIRED)
find_library(ZSTD_LIBRARY zstd)
find_package(OpenSSL REQUIRED)

include(cmake/dependencies.cmake)
FetchContent_MakeAvailable(awssdk)
FetchContent_MakeAvailable(glog)
eloqstore_provide_liburing()

# brpc: benchmark tools link it, and module mode compiles against its bthread
# headers (the embedding runtime links brpc there). Its plain
# find_path/find_library discovery of glog and liburing is pre-seeded with the
# in-tree builds above.
set(WITH_GLOG ON CACHE BOOL "brpc: log through glog")
set(IO_URING_ENABLED ON CACHE BOOL "brpc: io_uring based network")
set(BUILD_BRPC_TOOLS OFF CACHE BOOL "brpc: bundled tools")
set(GLOG_INCLUDE_PATH "${glog_SOURCE_DIR}/src;${glog_BINARY_DIR}"
    CACHE STRING "in-tree glog headers")
set(GLOG_LIB glog::glog CACHE STRING "in-tree glog target")
set(URING_INCLUDE_PATH ${URING_INCLUDE_PATH} CACHE PATH "in-tree liburing headers")
set(URING_LIB ${URING_LIB} CACHE FILEPATH "in-tree liburing archive")
FetchContent_MakeAvailable(brpc)
set(BRPC_INCLUDE_PATH ${brpc_SOURCE_DIR}/src ${brpc_BINARY_DIR}/output/include)

find_package(Git QUIET)
if (GIT_FOUND AND EXISTS "${PROJECT_SOURCE_DIR}/.git")
    # Update submodules as needed
    message(STATUS "Submodule update")
    execute_process(COMMAND ${GIT_EXECUTABLE} submodule update --init --recursive
            WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
            RESULT_VARIABLE GIT_SUBMOD_RESULT)
    if (NOT GIT_SUBMOD_RESULT EQUAL "0")
        message(FATAL_ERROR "git submodule update --init --recursive failed with ${GIT_SUBMOD_RESULT}, please checkout submodules")
    endif ()
endif ()

if (NOT EXISTS "${PROJECT_SOURCE_DIR}/external/concurrentqueue/CMakeLists.txt")
    message(FATAL_ERROR "The submodules were not downloaded! GIT_SUBMODULE was turned off or failed. Please update submodules and try again.")
endif ()
add_subdirectory(external/concurrentqueue)

add_subdirectory(external/abseil)

set(INI_SOURCES ${PROJECT_SOURCE_DIR}/external/inih/ini.c ${PROJECT_SOURCE_DIR}/external/inih/cpp/INIReader.cpp)

SET(ELOQ_STORE_INCLUDE
        ${URING_INCLUDE_PATH}
        ${Boost_INCLUDE_DIRS}
        ${PROJECT_SOURCE_DIR}/external
        ${PROJECT_SOURCE_DIR}/external/abseil
        ${PROJECT_SOURCE_DIR}/include
        ${PROJECT_SOURCE_DIR})
if (ELOQ_MODULE_ENABLED)
    list(APPEND ELOQ_STORE_INCLUDE ${BRPC_INCLUDE_PATH})
endif ()

set(ELOQ_STORE_SOURCES
        external/random.cc
        external/xxhash.c
        src/async_io_manager.cpp
        src/cloud_storage_service.cpp
        src/coding.cpp
        src/comparator.cpp
        src/compression.cpp
        src/eloq_store.cpp
        src/eloqstore_module.cpp
        src/file_gc.cpp
        src/write_pace.cpp
        src/global_registered_memory.cpp
        src/kill_point.cpp
        src/kv_separation_stats.cpp
        src/kv_options.cpp
        src/io_string_buffer.cpp
        src/replayer.cpp
        src/sdk_runtime/common.cpp
        src/sdk_runtime/manager.cpp
        src/sdk_runtime/worker.cpp
        src/storage/data_page.cpp
        src/storage/data_page_builder.cpp
        src/storage/index_page_builder.cpp
        src/storage/page_manager.cpp
        src/storage/mem_cached_page.cpp
        src/storage/cloud_backend.cpp
        src/storage/object_store.cpp
        src/storage/page.cpp
        src/storage/page_mapper.cpp
        src/storage/root_meta.cpp
        src/storage/data_stream.cpp
        src/storage/key_log.cpp
        src/storage/shard.cpp
        src/standby_service.cpp
        src/checkpoint_push.cpp
        src/tasks/archive_crond.cpp
        src/tasks/background_write.cpp
        src/tasks/batch_write_task.cpp
        src/tasks/write_buffer_aggregator.cpp
        src/tasks/prewarm_task.cpp
        src/tasks/read_task.cpp
        src/tasks/attach_shard_task.cpp
        src/tasks/detach_shard_task.cpp
        src/tasks/reopen_task.cpp
        src/tasks/scan_task.cpp
        src/tasks/task.cpp
        src/tasks/task_manager.cpp
        src/tasks/write_task.cpp
        src/types.cpp)

add_library(eloqstore STATIC ${ELOQ_STORE_SOURCES} ${INI_SOURCES})
set_target_properties(eloqstore PROPERTIES POSITION_INDEPENDENT_CODE ON)

target_include_directories(eloqstore PUBLIC ${ELOQ_STORE_INCLUDE})
target_include_directories(eloqstore PRIVATE ${LIBZMQ_INCLUDE_DIRS})
# PUBLIC: engine public headers (async_io_manager.h, kill_point.h) include
# glog/logging.h.
target_link_libraries(eloqstore PUBLIC glog::glog)
target_link_libraries(eloqstore PRIVATE ${URING_LIB} absl::flat_hash_map ${BOOST_CONTEXT_TARGET} ${CURL_LIBRARIES} jsoncpp_lib ${ZSTD_LIBRARY} aws-cpp-sdk-core OpenSSL::Crypto ${LIBZMQ_LIBRARIES})

set(ELOQ_STORE_CAPI_INCLUDE
        ${ELOQ_STORE_INCLUDE}
        ${PROJECT_SOURCE_DIR}/ffi/include)

add_library(eloqstore_capi SHARED ffi/src/eloqstore_capi.cpp)
set_target_properties(eloqstore_capi PROPERTIES
        OUTPUT_NAME "eloqstore_capi"
        POSITION_INDEPENDENT_CODE ON)
target_include_directories(eloqstore_capi PUBLIC ${ELOQ_STORE_CAPI_INCLUDE})
target_link_libraries(eloqstore_capi PRIVATE eloqstore)

install(TARGETS eloqstore eloqstore_capi
        ARCHIVE DESTINATION lib
        LIBRARY DESTINATION lib
        RUNTIME DESTINATION bin)
install(FILES include/eloq_store.h include/kv_options.h include/types.h
              ffi/include/eloqstore_capi.h
        DESTINATION include)

add_executable(page_checksum_tool tools/page_checksum_tool.cpp)
target_include_directories(page_checksum_tool PUBLIC ${ELOQ_STORE_INCLUDE})
target_link_libraries(page_checksum_tool PRIVATE eloqstore)

add_executable(manifest_check_tool tools/manifest_check_tool.cpp)
target_include_directories(manifest_check_tool PUBLIC ${ELOQ_STORE_INCLUDE})
target_link_libraries(manifest_check_tool PRIVATE eloqstore)


add_library(test_util STATIC src/test_utils.cpp)
target_link_libraries(test_util PUBLIC eloqstore absl::flat_hash_map)

option(SKIP_CREATE_BUCKET
       "Skip ObjectStore bucket creation check (intended for unit tests)"
       OFF)
if (SKIP_CREATE_BUCKET)
    target_compile_definitions(eloqstore PRIVATE ELOQ_SKIP_CREATE_BUCKET)
endif ()

option(WITH_UNIT_TESTS "build with unit tests" ON)
if (WITH_UNIT_TESTS)
    FetchContent_MakeAvailable(Catch2)
    list(APPEND CMAKE_MODULE_PATH ${catch2_SOURCE_DIR}/extras)
    add_subdirectory(tests)
endif ()

option(WITH_EXAMPLE "build with example" ON)
if (WITH_EXAMPLE)
    add_subdirectory(examples)
endif ()

option(WITH_DB_STRESS "build with stress tool" ON)
if (WITH_DB_STRESS)
    add_subdirectory(db_stress)
endif ()

option(WITH_BENCHMARK "build with benchmark tool" ON)
if (WITH_BENCHMARK)
    add_subdirectory(benchmark)
endif ()
