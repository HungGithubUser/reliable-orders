source ./common.sh
cd v2
step 60 'bash remove-protection.sh'
step 60 'bash remove-protection.sh known-measure'
step 600 'dotnet test --logger "console;verbosity=detailed"' | short
step 60 'git checkout src'; clean
step 60 'bash remove-protection.sh look-first'
step 600 'dotnet test' | short
step 60 'git checkout src'; clean
for name in $(bash remove-protection.sh); do bash remove-protection.sh $name > /dev/null && say "$name applies, $(git -C .. status --short | tr '\n' ' ')"; git checkout -q src; done
clean
