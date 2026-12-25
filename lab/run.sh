#!/bin/bash
# run.sh dotnet|rails 14|18 [twice]
cd $(dirname $0); H=pgkit93e-pg$2
if [ $1 = dotnet ]; then docker run --rm --network pgkit93e -v pgkit93e-app:/app:ro -v "$PWD/results:/out" mcr.microsoft.com/dotnet/sdk:10.0 dotnet /app/Lab.dll $H $3
else docker run --rm --network pgkit93e -e PGHOST=$H pgkit93e-rails bin/rails runner script/${3:-probes}.rb; fi
