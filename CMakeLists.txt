cmake_minimum_required(VERSION 4.2)
project(gpu_control_plane)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

include_directories(src)

add_library(gpu-control-plane-lib
        src/ClusterSpec.h
        src/Resource.h
        src/ClusterStore.cpp
        src/ClusterStore.h
        src/Metrics.cpp
        src/Metrics.h
        src/ReconcileQueue.cpp
        src/ReconcileQueue.h
        src/ReconcilerWorker.cpp
        src/ReconcilerWorker.h
        src/HttpServer.cpp
        src/HttpServer.h
        src/ClusterStatus.h)

add_executable(gpu-control-plane
        src/main.cpp
        src/ReconcilerPool.cpp
        src/ReconcilerPool.h)

include(FetchContent)

FetchContent_Declare(
        json
        URL https://github.com/nlohmann/json/releases/download/v3.11.3/json.tar.xz
)
FetchContent_MakeAvailable(json)


FetchContent_Declare(
        httplib
        URL https://github.com/yhirose/cpp-httplib/archive/refs/tags/v0.18.7.tar.gz
)
FetchContent_MakeAvailable(httplib)

target_link_libraries(gpu-control-plane-lib
        PUBLIC
        nlohmann_json::nlohmann_json
        httplib::httplib
)

target_link_libraries(gpu-control-plane
        PRIVATE
        gpu-control-plane-lib
)

FetchContent_Declare(
        googletest
        URL https://github.com/google/googletest/archive/refs/tags/v1.15.2.tar.gz
)
FetchContent_MakeAvailable(googletest)

enable_testing()

add_executable(gpu-control-plane-tests
        tests/Day1Test.cpp)

target_link_libraries(gpu-control-plane-tests
        PRIVATE
        gpu-control-plane-lib
        GTest::gtest_main
)

include(GoogleTest)
gtest_discover_tests(gpu-control-plane-tests)
