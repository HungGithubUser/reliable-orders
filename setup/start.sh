#!/usr/bin/env bash
# Makes shop-app.zip (the start version) in folder $1.
set -euo pipefail
kit=$(cd "$(dirname "$0")/.." && pwd); out=$1; t=$(mktemp -d)
git clone -q https://github.com/blackstonecan/ts-ecommerce-backend "$t/app"
cd "$t/app"; git checkout -q 1c7543bb7f8dfea8ad434788a872959794c12f50; git apply "$kit/setup/start.patch"; rm -rf .git
mkdir -p "$out"; zip -q -r "$out/shop-app.zip" .
