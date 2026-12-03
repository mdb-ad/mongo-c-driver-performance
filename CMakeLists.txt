cmake_minimum_required(VERSION 3.15)
project(mongo-c-performance)

set(CMAKE_MODULE_PATH ${CMAKE_MODULE_PATH} "${CMAKE_SOURCE_DIR}/build/cmake/")

find_package (Threads)

find_package(mongoc 2.0)
find_package(mongoac 0.1.0 CONFIG)

if (NOT mongoc_FOUND AND NOT mongoac_FOUND)
    message(FATAL_ERROR "Neither mongoc (>= 2.0) nor mongoac (>= 0.1.0) was found.")
endif ()

if (mongoc_FOUND)
    set(SOURCE_FILES
        ${CMAKE_SOURCE_DIR}/src/bson-performance.c
        ${CMAKE_SOURCE_DIR}/src/main.c
        ${CMAKE_SOURCE_DIR}/src/mongo-c-performance.h
        ${CMAKE_SOURCE_DIR}/src/mongo-c-performance.c
        ${CMAKE_SOURCE_DIR}/src/driver-performance.c
        ${CMAKE_SOURCE_DIR}/src/gridfs-performance.c
        ${CMAKE_SOURCE_DIR}/src/gridfs-parallel-performance.c
        ${CMAKE_SOURCE_DIR}/src/ldjson-performance.c
        ${CMAKE_SOURCE_DIR}/src/parallel-client-performance.c
    )

    add_executable(mongo-c-performance ${SOURCE_FILES})
    target_include_directories(
        mongo-c-performance
        PRIVATE
        ${MONGOC_INCLUDE_DIRS}
        ${CMAKE_SOURCE_DIR}/src
        ${CMAKE_BINARY_DIR}/src
    )
    target_link_libraries(
        mongo-c-performance
        PRIVATE
        mongoc::shared
        ${CMAKE_THREAD_LIBS_INIT}
    )
endif ()

if (mongoac_FOUND)
    find_package(bson 2.0 CONFIG REQUIRED)

    set(AC_SOURCE_FILES
        ${CMAKE_SOURCE_DIR}/src/ac/main.c
        ${CMAKE_SOURCE_DIR}/src/ac/mongo-ac-performance.h
        ${CMAKE_SOURCE_DIR}/src/ac/mongo-ac-performance.c
        ${CMAKE_SOURCE_DIR}/src/ac/bson-performance.c
        ${CMAKE_SOURCE_DIR}/src/ac/driver-performance.c
        ${CMAKE_SOURCE_DIR}/src/ac/ldjson-performance.c
        ${CMAKE_SOURCE_DIR}/src/ac/parallel-client-performance.c
    )

    add_executable(mongo-ac-performance ${AC_SOURCE_FILES})
    target_compile_features(mongo-ac-performance PRIVATE c_std_11)
    target_include_directories(mongo-ac-performance PRIVATE ${CMAKE_SOURCE_DIR}/src/ac)
    target_link_libraries(
        mongo-ac-performance
        PRIVATE
        mongoac::shared
        bson::shared
        ${CMAKE_THREAD_LIBS_INIT}
    )
    if (NOT MSVC)
        target_compile_options(mongo-ac-performance PRIVATE -Wall -Wextra)
    endif ()
endif ()
