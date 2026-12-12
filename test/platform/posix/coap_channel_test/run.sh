#!/bin/bash
# Platform test of the POSIX (libcoap) CoAP channel: one process, the channel talks to its own server over loopback.
set -e
cd "$(dirname "$0")"

cmake -B build
cmake --build build -j

./build/app
echo "All tests passed."
