#!/bin/sh
# Runs inside the SDK container: /t = tools/snippets, /ro = reliable-orders, /out = results, /b = build cache.
set -e
[ "$1" = fresh ] && rm -rf /b/*
mkdir -p /b/refs /b/checker /b/lists
export DOTNET_CLI_TELEMETRY_OPTOUT=1 DOTNET_NOLOGO=1
for p in main oldest newest mt832 wolverine; do
  mkdir -p /b/refs/$p
  if ! cmp -s /t/refs/$p/$p.csproj /b/refs/$p/$p.csproj || [ ! -s /b/lists/$p ]; then
    rm -rf /b/refs/$p/*; cp /t/refs/$p/$p.csproj /b/refs/$p/
    dotnet msbuild /b/refs/$p/$p.csproj -restore -v:q -t:ResolveReferences -getItem:ReferencePath > /b/lists/$p.json || { cat /b/lists/$p.json; exit 1; }
    grep -o '"Identity": "[^"]*"' /b/lists/$p.json | sed 's/.*: "//; s/"$//' > /b/lists/$p
  fi
done
cp /t/checker/* /b/checker/
dotnet build /b/checker/Checker.csproj -c Release -v q -clp:NoSummary -o /b/checker/out
dotnet /b/checker/out/Checker.dll /out/jobs.json /out/results.json /b/lists /ro
