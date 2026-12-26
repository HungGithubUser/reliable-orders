#!/usr/bin/env bash
# Starts the server, then every framework one after the other.
set -uo pipefail
node server.mjs > server.txt 2>&1 &
curl -s --retry 30 --retry-delay 1 --retry-connrefused http://127.0.0.1:5100/health; echo
(cd ts && node run.mjs) &
(cd dotnet && dotnet out/lab.dll) &
wait %2 %3
for fw in langchain pydanticai openaiagents crewai crewaitext; do
  v=$fw; [ $fw = crewaitext ] && v=crewai
  pids=(); for s in 0 1 2 3; do python/venv-$v/bin/python python/run.py $fw $s 4 < /dev/null > out-$fw-$s.txt 2>&1 & pids+=($!); done
  wait "${pids[@]}"
  cat out-$fw-*.txt | grep -a '^RUN|' ; echo "OTHER $fw"; cat out-$fw-*.txt | grep -av '^RUN|' | tail -${TAIL:-15}
done
# The caller starts a stopped run again, with the same tool and key.
for fw in langchain pydanticai; do
  FAULTS='lost1 lost1k' POLICIES=rerun python/venv-$fw/bin/python python/run.py $fw 0 1 < /dev/null 2>&1 | grep -a '^RUN|'
done
echo SERVER; tail -20 server.txt
