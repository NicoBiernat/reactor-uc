cmake_minimum_required(VERSION 3.20.0)
project(reactor-uc-posix-coap-channel-test LANGUAGES C)

set(PLATFORM "POSIX" CACHE STRING "Platform to target")
set(FEDERATED ON CACHE BOOL "Compile with federated sources")
set(NETWORK_CHANNEL_COAP ON CACHE BOOL "Use the CoAP NetworkChannel")

# Short ACK timeout, so that the tests with an unreachable peer are quick.
add_compile_definitions(COAP_UDP_IP_CHANNEL_ACK_TIMEOUT_MS=100)

set(REACTOR_UC_PATH ${CMAKE_CURRENT_LIST_DIR}/../../../..)
add_subdirectory(${REACTOR_UC_PATH} reactor-uc)

add_library(Unity STATIC ${REACTOR_UC_PATH}/external/Unity/src/unity.c)
target_include_directories(Unity PUBLIC ${REACTOR_UC_PATH}/external/Unity/src)

add_executable(app main.c)
target_link_libraries(app PRIVATE reactor-uc Unity)
