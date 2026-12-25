source ${0:A:h}/lib.sh
CLEAN=/usr/bin:/bin:/usr/sbin:/sbin
print "== machine"; uname -a; [[ $OSTYPE == darwin* ]] && sw_vers; zsh --version; grep --version | head -1
print "== timeout"
run timeout-clean "PATH=$CLEAN; timeout 150 sleep 1"
run timeout-runner "whence -a timeout gtimeout; timeout 3 sleep 10"
if [[ $OSTYPE == darwin* ]]; then
  brew list --versions coreutils || brew install -q coreutils 2>&1 | tail -3
  run timeout-brew 'ls -l $(brew --prefix)/bin | grep -E "timeout"; timeout 3 sleep 10'
  run timeout-brew-g 'gtimeout 3 sleep 10'
fi
cat > ~/parent.sh <<'X'
#!/bin/sh
sleep 77 &
wait
X
chmod +x ~/parent.sh
run timeout-perl "perl -e 'alarm shift; exec @ARGV' 3 ~/parent.sh"
run timeout-perl-left 'pgrep -fl "sleep 77"; pkill -f "sleep 77"'
run timeout-children "(timeout 3 ~/parent.sh || gtimeout 3 ~/parent.sh); echo code \$?; pgrep -fl 'sleep 77'"
pkill -f "sleep 77"

print "== search"
zsh $KIT/search.sh

print "== git"
export HOME=$HOME
work git
mkdir zip; printf 'line one\r\nold line\r\nline three\r\n' > zip/app.txt; printf '*.log\n' > zip/.gitignore
mkdir -p src; cp zip/app.txt src/app.txt
cat > fix.patch <<'X'
diff --git a/app.txt b/app.txt
--- a/app.txt
+++ b/app.txt
@@ -1,3 +1,4 @@
 line one
-old line
+new line
+added line
 line three
X
run unpack 'zip -qr z.zip zip; mkdir u; cd u; unzip -q ../z.zip; ls -A zip'
run git-status-zip 'cd zip && git status'
run git-commit-fresh 'mkdir -p ~/w-git/home; export HOME=~/w-git/home; cp -R zip id && cd id && git init -q && git add -A && git commit -q -m start; git log --format="%an <%ae>" | sed "s/@.*/@.../"'
git config --global user.name Example; git config --global user.email example@example.invalid; git config --global init.defaultBranch main
run apply-nested-noinit 'git init -q outer; cp -R zip outer/copy; cd outer/copy; git apply --ignore-whitespace ../../fix.patch; echo "code $?"; grep -c "new line" app.txt'
run apply-nested-init 'cd outer/copy; git init -q; git apply --ignore-whitespace ../../fix.patch; echo "code $?"; grep -c "new line" app.txt; od -c app.txt | head -5'
run apply-plain-crlf 'cp -R zip p1; cd p1; git init -q; git apply ../fix.patch; echo "code $?"; grep -c "new line" app.txt'
run apply-outside-git 'cp -R zip p2; cd p2; git apply --ignore-whitespace ../fix.patch; echo "code $?"; grep -c "new line" app.txt'
run apply-anchor 'cd outer/copy; grep -c "^new line$" app.txt; grep -c "^line one$" app.txt'
