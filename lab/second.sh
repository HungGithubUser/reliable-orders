source ./common.sh
cd v2
step 600 'dotnet test --logger "console;verbosity=detailed"' | short
say "build folders outside v2: $(find .. -path ../v2 -prune -o \( -name bin -o -name obj \) -print | wc -l)"
step 60 'bash remove-protection.sh named-choice'; git status --short
step 600 'dotnet test --logger "console;verbosity=detailed"' | short
step 60 'git checkout src'; clean
step 60 'bash remove-protection.sh named-choice'
step 60 'bash remove-protection.sh known-measure'; git diff --stat; diff src/Worker/Checks.cs ../src/Worker/Checks.cs
step 600 'dotnet test --logger "console;verbosity=detailed"' | short
step 60 'git checkout src'; clean
step 600 'dotnet test' | short
