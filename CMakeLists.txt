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

find_package(simdjson CONFIG REQUIRED)
find_package(boost_beast CONFIG REQUIRED)
find_package(OpenSSL REQUIRED)

target_link_libraries(bot PRIVATE
    simdjson::simdjson
    Boost::beast
    OpenSSL::SSL
    OpenSSL::Crypto
)