KIT=${0:A:h}
MACHINE="$(uname -s)-$(uname -m)"
# run ID 'command': runs it, prints the output and the exit code
run() { print -r -- ""; print -r -- "### $1 \$ $2"; ( eval "$2" ) 2>&1 | tail -${3:-25} | cut -c1-260; print -r -- "RESULT|$1|$MACHINE|exit ${pipestatus[1]}"; }
export GIT_CONFIG_COUNT=0
work() { rm -rf ~/w-$1; mkdir -p ~/w-$1; cd ~/w-$1; }
