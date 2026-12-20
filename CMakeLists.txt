cmake_minimum_required(VERSION 3.25)
project(crypto_bot VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

add_library(project_options INTERFACE)
target_include_directories(project_options INTERFACE src)

# Enable strict warnings for our targets only (imported libraries are treated as SYSTEM)
if(MSVC)
    target_compile_options(project_options INTERFACE /W4)
else()
    target_compile_options(project_options INTERFACE -Wall -Wextra -Wpedantic)
endif()

function(apply_project_options target)
    target_link_libraries(${target} PRIVATE project_options)
    set_target_properties(${target} PROPERTIES COMPILE_WARNING_AS_ERROR ON)
endfunction()

find_package(Threads REQUIRED)
find_package(simdjson CONFIG REQUIRED)
find_package(boost_beast CONFIG REQUIRED)
find_package(OpenSSL REQUIRED)

target_link_libraries(project_options INTERFACE Threads::Threads)

add_executable(bot
    src/main.cpp
)
apply_project_options(bot)
target_link_libraries(bot PRIVATE
    simdjson::simdjson
    Boost::beast
    OpenSSL::SSL
    OpenSSL::Crypto
)

enable_testing()

add_executable(parser_unit_tests
    tests/parser_unit_tests.cpp
)
apply_project_options(parser_unit_tests)
target_link_libraries(parser_unit_tests PRIVATE
    simdjson::simdjson
)
add_test(NAME parser_unit_tests COMMAND parser_unit_tests)

add_executable(network_app_tests
    tests/network_app_tests.cpp
)
apply_project_options(network_app_tests)
target_link_libraries(network_app_tests PRIVATE
    simdjson::simdjson
    Boost::beast
    OpenSSL::SSL
    OpenSSL::Crypto
)
add_test(NAME network_app_tests COMMAND network_app_tests)

add_executable(engine_tests
    tests/engine_tests.cpp
)
apply_project_options(engine_tests)
add_test(NAME engine_tests COMMAND engine_tests)

option(BUILD_BENCHMARKS "Build L2 hot-path benchmarks" OFF)
if(BUILD_BENCHMARKS)
    add_executable(benchmark_l2
        benchmarks/benchmark_l2.cpp
    )
    apply_project_options(benchmark_l2)
    target_link_libraries(benchmark_l2 PRIVATE
        simdjson::simdjson
    )
endif()
