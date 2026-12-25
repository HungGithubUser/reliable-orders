source ./common.sh
step 600 'dotnet test' | short
say "build folders in v2: $(find v2 -name bin -o -name obj | wc -l)"
step 600 'dotnet test --logger "console;verbosity=detailed"' | short
step 60 'bash remove-protection.sh look-first'; git status --short
step 600 'dotnet test' | short
step 60 'git checkout src'; clean
cd v2; step 600 'dotnet test' | short; cd ..
say "root again, now with a built v2"
step 600 'dotnet test' | short
clean
