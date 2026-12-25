#!/usr/bin/env bash
# Makes a project from the current Aspire starter template and adds one endpoint that calls an MCP tool.
set -euo pipefail
W=$1
SRC=$2
export MSBUILDDISABLENODEREUSE=1 DOTNET_CLI_USE_MSBUILD_SERVER=0 DOTNET_NOLOGO=1 DOTNET_CLI_TELEMETRY_OPTOUT=1
mkdir -p "$W"
cd "$W"
echo "== dotnet $(dotnet --version)"
echo "== install templates"
dotnet new install Aspire.ProjectTemplates > install.log 2>&1 < /dev/null || { cat install.log; exit 1; }
grep -iE 'Success|aspire-starter ' install.log
echo "== new aspire-starter"
dotnet new aspire-starter -n Shop -o Shop --skipRestore > new.log 2>&1 < /dev/null || { cat new.log; exit 1; }
tail -4 new.log
cd Shop
echo "== files"
find . -maxdepth 2 -type f | sort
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
dotnet add Shop.ApiService/Shop.ApiService.csproj package ModelContextProtocol --version 2.5.0 --no-restore > ../add.log 2>&1 < /dev/null || { cat ../add.log; exit 1; }
tail -2 ../add.log
grep -n "PackageReference" Shop.ApiService/Shop.ApiService.csproj
echo "== build"
dotnet build Shop.ApiService/Shop.ApiService.csproj -c Release -v q --nologo -nodeReuse:false > ../build.log 2>&1 < /dev/null || { tail -40 ../build.log; exit 1; }
tail -6 ../build.log
echo "== resolved packages"
dotnet list Shop.ApiService/Shop.ApiService.csproj package --include-transitive > ../list.log 2>&1 < /dev/null || true
grep -iE 'Resilience|ModelContextProtocol|Polly|Extensions\.Http |ServiceDiscovery' ../list.log || true
echo "== Extensions.cs sha256 after build"
sha256sum Shop.ServiceDefaults/Extensions.cs
DLL=$(find "$W/Shop/Shop.ApiService/bin/Release" -name Shop.ApiService.dll | head -1)
echo "BUILT $DLL"
