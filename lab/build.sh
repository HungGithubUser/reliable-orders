#!/bin/bash
cd $(dirname $0); docker build -q -t pgkit93e-rails rails
mkdir -p results
docker run --rm -v "$PWD/dotnet:/src:ro" -v pgkit93e-app:/app -v pgkit93e-nuget:/root/.nuget mcr.microsoft.com/dotnet/sdk:10.0 bash -c 'mkdir -p /tmp/b && cp /src/* /tmp/b && cd /tmp/b && dotnet publish -c Release -o /app -v q 2>&1 | tail -20'
