#!/usr/bin/env bash
# Builds the same source against three EF Core versions, each in its own folder.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd); out=$1
curl -sSL https://dot.net/v1/dotnet-install.sh -o "$out/install.sh"
bash "$out/install.sh" --version 11.0.101 --install-dir "$out/dn11" > /dev/null
for v in 9 10 11; do
  mkdir -p "$out/src$v"; cp "$here"/*.cs "$here"/*.csproj "$out/src$v/"
  EfMajor=$v "$out/dn11/dotnet" publish "$out/src$v/App.csproj" -c Release -o "$out/app$v" -v q --nologo
done
