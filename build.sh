#!/bin/sh
# Статическая сборка alice_say под aarch64 и armhf (WSL/Linux)
set -e
cd "$(dirname "$0")"
mkdir -p bin
CFLAGS="-Os -std=gnu99 -Wall -Wextra -static -s"
aarch64-linux-gnu-gcc $CFLAGS -o bin/alice_say.arm64 alice_say.c
arm-linux-gnueabihf-gcc $CFLAGS -o bin/alice_say.armhf alice_say.c
ls -la bin
