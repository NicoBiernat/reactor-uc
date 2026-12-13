cmake_minimum_required(VERSION 3.20.0)
project(reactor-uc-posix-coap-channel-federated-test LANGUAGES C)

set(PLATFORM "POSIX" CACHE STRING "Platform to target")
set(FEDERATED ON CACHE BOOL "Compile with federated sources")
set(NETWORK_CHANNEL_COAP ON CACHE BOOL "Use the CoAP NetworkChannel")

add_subdirectory(${CMAKE_CURRENT_LIST_DIR}/../../../.. reactor-uc)

# The federates run on the same host with different loopback addresses (see run.sh): every federate identifies its
# peer by its IP address, and both CoAP servers use the same port.
add_executable(sender sender.c)
target_link_libraries(sender PRIVATE reactor-uc)
target_compile_definitions(sender PRIVATE REMOTE_IP_ADDRESS="127.0.0.2")

# The same sender with a lossy connection: its messages are sent non-confirmable. The receiver exits on the first
# message that arrives, and the sender sends one every second, so a lost message only delays the test.
add_executable(sender_lossy sender.c)
target_link_libraries(sender_lossy PRIVATE reactor-uc)
target_compile_definitions(sender_lossy PRIVATE REMOTE_IP_ADDRESS="127.0.0.2" LOSSY_CONNECTION=true)

add_executable(receiver receiver.c)
target_link_libraries(receiver PRIVATE reactor-uc)
target_compile_definitions(receiver PRIVATE REMOTE_IP_ADDRESS="127.0.0.1")
