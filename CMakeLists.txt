cmake_minimum_required(VERSION 3.25)
project(crypto_bot VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

add_executable(bot
    src/main.cpp
)

target_include_directories(bot PRIVATE src)

# Enable strict warnings for our target only (imported libraries are treated as SYSTEM)
if(MSVC)
    target_compile_options(bot PRIVATE /W4)
else()
    target_compile_options(bot PRIVATE -Wall -Wextra -Wpedantic)
endif()
set_target_properties(bot PROPERTIES COMPILE_WARNING_AS_ERROR ON)

find_package(simdjson CONFIG REQUIRED)
find_package(boost_beast CONFIG REQUIRED)
find_package(OpenSSL REQUIRED)

target_link_libraries(bot PRIVATE
    simdjson::simdjson
    Boost::beast
    OpenSSL::SSL
    OpenSSL::Crypto
)

enable_testing()

add_executable(audit_tests
    tests/audit_tests.cpp
)

target_include_directories(audit_tests PRIVATE src)

if(MSVC)
    target_compile_options(audit_tests PRIVATE /W4)
else()
    target_compile_options(audit_tests PRIVATE -Wall -Wextra -Wpedantic)
endif()
set_target_properties(audit_tests PROPERTIES COMPILE_WARNING_AS_ERROR ON)

target_link_libraries(audit_tests PRIVATE
    simdjson::simdjson
    Boost::beast
    OpenSSL::SSL
    OpenSSL::Crypto
)

add_test(NAME audit_tests COMMAND audit_tests)

add_executable(engine_tests
    tests/engine_tests.cpp
)

target_include_directories(engine_tests PRIVATE src)

if(MSVC)
    target_compile_options(engine_tests PRIVATE /W4)
else()
    target_compile_options(engine_tests PRIVATE -Wall -Wextra -Wpedantic)
endif()
set_target_properties(engine_tests PROPERTIES COMPILE_WARNING_AS_ERROR ON)

add_test(NAME engine_tests COMMAND engine_tests)
