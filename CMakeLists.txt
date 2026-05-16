cmake_minimum_required(VERSION 4.2)
project(gpu_control_plane)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

include_directories(src)

add_executable(gpu-control-plane
        src/ClusterSpec.h
        src/main.cpp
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


target_link_libraries(gpu-control-plane
        PRIVATE
        nlohmann_json::nlohmann_json
        httplib::httplib
)
