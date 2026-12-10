#!/bin/bash
# Build mempeek.dylib. Needs the Xcode command-line clang (provides libproc).
set -eu
cd "$(dirname "$0")"
clang -dynamiclib -O2 -Wall -o mempeek.dylib mempeek.c
echo "built $(pwd)/mempeek.dylib"
