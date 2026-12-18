#!/bin/sh
set -eu

if [ "$#" -ne 2 ]; then
    printf 'usage: %s OLD_VERSION NEW_VERSION\n' "$0" >&2
    exit 2
fi

cd "$(dirname "$0")/.."
uv version --no-sync -- "$2"
