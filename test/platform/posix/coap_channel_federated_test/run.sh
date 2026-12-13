#!/bin/bash
# Federated test of the POSIX (libcoap) CoAP channel with two federates (sender and receiver) on the same host.
# Each federate binds its CoAP server and client to its own loopback address (LF_COAP_HOST), because peers are
# identified by their IP address. 127.0.0.2 is a loopback address on Linux; on macOS/BSD add it first, e.g.
# `sudo ifconfig lo0 alias 127.0.0.2`.
# Runs twice: with a reliable connection (sender) and with a @lossy one (sender_lossy).
set -e
cd "$(dirname "$0")"

cmake -B build
cmake --build build -j

set +e

run_test() {
  local sender=$1
  echo "Running $sender and receiver"

  # Start the sender with a 60-second timeout
  LF_COAP_HOST=127.0.0.1 timeout 60 ./build/$sender &
  pid1=$!

  # Wait for 1 second (the sender keeps trying to connect)
  sleep 1

  # Start the receiver with a 60-second timeout
  LF_COAP_HOST=127.0.0.2 timeout 60 ./build/receiver &
  pid2=$!

  # Wait for both binaries to complete or timeout
  wait $pid1
  exit_code_sender=$?

  wait $pid2
  exit_code_receiver=$?

  echo "Test completed"

  # Check if timeout occurred
  if [ $exit_code_sender -eq 124 ]; then
    echo "Error $sender timed out"
    echo "Test failed"
    exit 1
  else
    echo "Exit code of $sender: $exit_code_sender"
  fi

  if [ $exit_code_receiver -eq 124 ]; then
    echo "Error receiver timed out"
    echo "Test failed"
    exit 1
  else
    echo "Exit code of receiver: $exit_code_receiver"
  fi

  # Check exit code
  if [[ $exit_code_receiver -ne 0 ]]; then
    echo "Error: Receiver did not receive the message"
    exit 1
  fi
}

run_test sender
run_test sender_lossy

echo "All tests passed."
