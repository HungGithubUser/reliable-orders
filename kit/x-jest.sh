source ${0:A:h}/lib.sh
git config --global user.name Example; git config --global user.email example@example.invalid
print "== one worker"
work jest; print '{ "name":"shop","version":"1.0.0","private":true }' > package.json; npm install --silent -D jest@30
for i in 1 2 3 4; do print "test('t', async () => { process.stderr.write('PID ' + process.pid + '\\\\n'); await new Promise(r => setTimeout(r, 500)); });" > $i.test.js; done
run jest-default 'npx jest 2>&1 | grep -o "PID [0-9]*" | sort -u | wc -l'
run jest-one 'npx jest --runInBand 2>&1 | grep -o "PID [0-9]*" | sort -u | wc -l'
