#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
go build -trimpath -o scripts/omac-llm-proxy .
