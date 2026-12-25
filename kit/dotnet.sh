source ${0:A:h}/lib.sh
export DOTNET_CLI_TELEMETRY_OPTOUT=1 DOTNET_NOLOGO=1
work dotnet; dotnet --version
dotnet new xunit -o shop >/dev/null; cd shop
run dotnet-no-lock 'dotnet restore --locked-mode; ls packages.lock.json'
sed -i.bak 's#<PropertyGroup>#<PropertyGroup><RestorePackagesWithLockFile>true</RestorePackagesWithLockFile>#' *.csproj; rm *.bak
dotnet restore -v q; rm -rf obj
run dotnet-lock-ok 'dotnet restore --locked-mode'
run dotnet-test 'dotnet test --no-restore'
grep -n -o 'Include="xunit" Version="[^"]*"' *.csproj
sed -i.bak 's#Include="xunit" Version="[^"]*"#Include="xunit" Version="2.9.0"#' *.csproj; rm *.bak
run dotnet-lock-changed 'dotnet restore --locked-mode'
run dotnet-tf 'grep -n TargetFramework *.csproj'
