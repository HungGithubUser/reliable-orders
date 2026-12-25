source ${0:A:h}/lib.sh
CLEAN=/usr/bin:/bin:/usr/sbin:/sbin
print "== time limit without timeout"
cat > ~/parent.sh <<'X'
#!/bin/sh
sleep 77 &
wait
X
chmod +x ~/parent.sh
[[ $OSTYPE == darwin* ]] && { brew install -q coreutils 2>&1 | tail -2; run limit-which 'ls $(brew --prefix)/bin | grep timeout'; run limit-g 'gtimeout 3 ~/parent.sh; echo code $?; pgrep -fl "sleep 77"'; }
pkill -f "sleep 77"
run limit-timeout 'timeout 3 ~/parent.sh; echo code $?; pgrep -fl "sleep 77"'
