#!/usr/bin/env bash
# Makes a project from the current Aspire starter template and adds one endpoint that calls an MCP tool.
set -euo pipefail
W=$1
SRC=$2
mkdir -p "$W"
cd "$W"
echo "== dotnet $(dotnet --version)"
echo "== install templates"
dotnet new install Aspire.ProjectTemplates 2>&1 | tail -20
echo "== new aspire-starter"
dotnet new aspire-starter -n Shop -o Shop 2>&1 | tail -8
cd Shop
echo "== files"
find . -maxdepth 2 -type f -not -path './.git/*' | sort
echo "== ServiceDefaults project"
cat Shop.ServiceDefaults/Shop.ServiceDefaults.csproj
echo "== ApiService project (from the template)"
cat Shop.ApiService/Shop.ApiService.csproj
echo "== Extensions.cs sha256"
sha256sum Shop.ServiceDefaults/Extensions.cs
echo "== Extensions.cs"
cat Shop.ServiceDefaults/Extensions.cs
echo "== end Extensions.cs"
cp "$SRC/ApiProgram.cs" Shop.ApiService/Program.cs
echo "== add package"
dotnet add Shop.ApiService/Shop.ApiService.csproj package ModelContextProtocol --version 2.5.0 2>&1 | tail -4
echo "== build"
dotnet build Shop.ApiService/Shop.ApiService.csproj -c Release -v q --nologo 2>&1 | tail -25
echo "== resolved packages"
dotnet list Shop.ApiService/Shop.ApiService.csproj package --include-transitive 2>&1 | grep -iE 'Resilience|ModelContextProtocol|Polly|Extensions\.Http |ServiceDiscovery' || true
echo "== Extensions.cs sha256 after build"
sha256sum Shop.ServiceDefaults/Extensions.cs
DLL=$(find "$W/Shop/Shop.ApiService/bin/Release" -name Shop.ApiService.dll | head -1)
echo "BUILT $DLL"
