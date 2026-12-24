#!/bin/bash
# Checks whether this Mac can run a Rails and a .NET project with a real database.
#
#   bash mac-mini-check.sh          looks at the tools, then asks one question
#   bash mac-mini-check.sh --yes    does not ask (for automated runs)
#
# It installs nothing, never uses sudo and deletes nothing of yours. It writes only
# in ~/mac-mini-check (another folder: MAC_CHECK_DIR=/some/path), and to Docker:
# the images the samples need. Answer "n" and nothing is written at all.
# Works with the bash 3.2 that comes with macOS.
# Exit: 0 all good, 1 something is missing or failed, 2 did not start, 130 stopped.
set -u

yes=0
case "${1:-}" in
  "") ;;
  --yes) yes=1 ;;
  *) sed -n '2,11s/^# \{0,1\}//p' "$0"; exit 2 ;;
esac
[ "$(uname -s)" = Darwin ] || { echo "This check is for a Mac."; exit 2; }
[ "$(id -u)" -ne 0 ] || { echo "Run this as yourself, without sudo."; exit 2; }

base=${MAC_CHECK_DIR:-$HOME/mac-mini-check}
case "$base" in /*) ;; *) echo "MAC_CHECK_DIR must be a full path."; exit 2 ;; esac
marker=$base/.made-by-mac-mini-check
if [ -e "$base" ] && [ ! -f "$marker" ]; then
  echo "$base already exists and is not from this check. Nothing was changed."
  echo "Choose another folder:  MAC_CHECK_DIR=\"\$HOME/mac-check-2\" bash mac-mini-check.sh"
  exit 2
fi

report="" # the lines for the result file
bad=0     # number of missing tools and failed samples
say() { echo "$1"; report="$report$1
"; }
line() { say "$(printf '%-8s %-14s %s' "$1" "$2" "$3")"; }
missing() { bad=$((bad + 1)); line MISSING "$1" "$2"; }

# limited SECONDS command...: macOS has no "timeout", and a starting Docker can hang.
limited() {
  local secs=$1 pid dog rc
  shift
  "$@" </dev/null &
  pid=$!
  (sleep "$secs"; kill "$pid") >/dev/null 2>&1 &
  dog=$!
  wait "$pid"; rc=$?
  kill "$dog" 2>/dev/null
  wait "$dog" 2>/dev/null
  return "$rc"
}

# Tools can be installed without being on the PATH of this window. Look there too, last.
old_path=$PATH
for dir in /opt/homebrew/bin /usr/local/bin /usr/local/share/dotnet "$HOME/.dotnet" \
  "$HOME/.rbenv/shims" "$HOME/.docker/bin" /Applications/Docker.app/Contents/Resources/bin; do
  case ":$PATH:" in *":$dir:"*) ;; *) [ -d "$dir" ] && PATH=$PATH:$dir ;; esac
done
export PATH
off_path() { # a note when the tool was only found in the extra places
  if ! (PATH=$old_path; command -v "$1") >/dev/null 2>&1; then echo " (not on your PATH)"; fi
}

echo "Looking at this Mac. Nothing is changed."
echo
cpu=$(uname -m)
[ "$(sysctl -n sysctl.proc_translated 2>/dev/null)" = 1 ] && cpu="arm64, but this Terminal runs under Rosetta"
macos=$(sw_vers -productVersion)
free_gb=$(df -Pk "$HOME" | awk 'NR==2 {print int($4 / 1048576)}')
line info macOS "$macos, $cpu, $(sysctl -n machdep.cpu.brand_string 2>/dev/null)"
line info memory "$(($(sysctl -n hw.memsize) / 1073741824)) GB"
if [ "${macos%%.*}" -lt 14 ]; then line WARNING macOS ".NET 10 needs macOS 14 or newer"; fi
if [ "$free_gb" -ge 15 ]; then line ok disk "$free_gb GB free"; else line WARNING disk "$free_gb GB free, 15 GB is safer"; fi

# Without Apple's command line tools, /usr/bin/git only opens an install window. Do not touch it then.
has_git=0
git_bin=$(command -v git)
if [ -z "$git_bin" ] || { [ "$git_bin" = /usr/bin/git ] && ! xcode-select -p >/dev/null 2>&1; }; then
  missing git "install: xcode-select --install"
elif v=$(limited 60 git --version 2>/dev/null); then
  has_git=1; line ok git "${v#git version }$(off_path git)"
else
  missing git "found but does not start; run: git --version"
fi

has_docker=0
if ! command -v docker >/dev/null 2>&1; then
  missing docker "install Docker Desktop: https://www.docker.com/products/docker-desktop"
elif ! v=$(limited 30 docker info --format '{{.ServerVersion}}, {{.NCPU}} CPUs, {{.MemTotal}} bytes memory' 2>/dev/null) || [ -z "${v%%,*}" ]; then
  missing docker "installed, but not running: open Docker Desktop, wait until it says running, try again"
elif ! c=$(limited 30 docker compose version --short 2>/dev/null); then
  missing docker "runs, but 'docker compose' is missing: update Docker Desktop"
else
  has_docker=1; line ok docker "$v, compose $c$(off_path docker)"
fi

has_dotnet=0
if ! command -v dotnet >/dev/null 2>&1; then
  missing dotnet "install the .NET 10 SDK: https://dotnet.microsoft.com/download"
else
  sdks=$(limited 60 dotnet --list-sdks 2>/dev/null | awk '/^10\./ {print $1}' | tr '\n' ' ')
  case "$sdks" in
    10.*) has_dotnet=1; line ok dotnet "SDK $sdks$(off_path dotnet)" ;;
    *) missing dotnet "found, but without SDK 10: https://dotnet.microsoft.com/download" ;;
  esac
fi

if command -v brew >/dev/null 2>&1; then line ok homebrew "found$(off_path brew)"; else missing homebrew "needed for Ruby: https://brew.sh"; fi
if command -v rbenv >/dev/null 2>&1; then line ok rbenv "found$(off_path rbenv)"; else missing rbenv "install: brew install rbenv ruby-build"; fi

ruby_help="install 3.4 with rbenv: rbenv install -l, rbenv install 3.4.x, rbenv global 3.4.x"
if ! command -v ruby >/dev/null 2>&1; then
  missing ruby "$ruby_help"
elif ! v=$(limited 60 ruby -e 'print RUBY_VERSION' 2>/dev/null); then
  missing ruby "found but does not start; $ruby_help"
elif ! limited 60 ruby -e 'exit((RUBY_VERSION.split(".").map(&:to_i) <=> [3, 4]) >= 0)' 2>/dev/null; then
  missing ruby "is $v, too old; $ruby_help"
else
  line ok ruby "$v$(off_path ruby)"
  if limited 60 ruby -e 'require "minitest/autorun"; class T < Minitest::Test; def test_it; assert_equal 2, 1 + 1; end; end' >/dev/null 2>&1; then
    line ok minitest "a small test passes"
  else
    missing minitest "install: gem install minitest"
  fi
  if v=$(limited 60 rubocop --version 2>/dev/null); then line ok rubocop "$v"; else missing rubocop "install: gem install rubocop"; fi
fi

echo
if [ "$has_git" = 1 ] && { [ "$has_docker" = 1 ] || [ "$has_dotnet" = 1 ]; }; then
  echo "Next: download two public sample projects and run what can run here."
  echo "This can take 5 to 20 minutes and a few GB of downloads. You can leave it alone."
else
  echo "Too much is missing to run the samples. Next: save the lines above in a file."
fi
echo "Everything goes in $base, except the images Docker downloads."
if [ "$yes" = 0 ]; then
  printf 'Go on? [y/N] '
  answer=""
  read -r answer || echo
  case "$answer" in
    y | Y | yes | Yes | YES) ;;
    *) echo "Stopped. Nothing was written."; exit 1 ;;
  esac
fi

stamp=$(date +%Y%m%d-%H%M%S)
run=$base/run-$stamp-$$
mkdir -p "$run" "$base/tmp" && : >"$marker" || { echo "Cannot write in $base."; exit 2; }
result=$base/result.txt

# Take the user name, full name, computer name and home folder out of the text.
hide() {
  local name parts script=""
  add() { # literal text, replacement; short names only as whole words
    local text
    text=$(printf '%s' "$1" | sed 's/[][\\.*^$|/]/\\&/g')
    case ${#1} in
      0 | 1) ;;
      2 | 3) script="$script
s/[[:<:]]$text[[:>:]]/$2/g" ;;
      *) script="$script
s/$text/$2/g" ;;
    esac
  }
  add "$HOME" "~"
  add HungGithubUser "(samples)"
  for name in "$(scutil --get ComputerName 2>/dev/null)" "$(scutil --get LocalHostName 2>/dev/null)" "$(hostname -s 2>/dev/null)"; do
    case "$name" in Mac | mac | localhost) ;; *) add "$name" "(computer)" ;; esac
  done
  add "$(id -un)" "(user)"
  parts=$(id -F 2>/dev/null)
  add "$parts" "(user)"
  set -f
  for name in $parts; do add "$name" "(user)"; done
  set +f
  LC_ALL=C sed "$script"
}
save() {
  {
    echo "Mac check, $(date '+%Y-%m-%d %H:%M')"
    printf '%s' "$report"
    echo "$1"
  } | hide >"$result"
}

kill_tree() {
  local child
  for child in $(pgrep -P "$1" 2>/dev/null); do kill_tree "$child"; done
  kill "$1" 2>/dev/null
}
job="" project=""
compose_down() { # only the containers, network and test image of this run
  [ -n "$project" ] || return 0
  limited 120 docker compose -p "$project" -f "$run/rails/compose.yml" down -v --rmi local >>"$run/rails-cleanup.log" 2>&1
  project=""
}
stopped() {
  trap '' INT TERM HUP
  echo
  echo "Stopping."
  [ -z "$job" ] || kill_tree "$job"
  compose_down
  save "Stopped before the end."
  echo "Stopped. What was found so far: $result"
  exit 130
}
trap stopped INT TERM HUP

# Keep every cache of .NET and Docker's builder in our own folder too.
export TMPDIR=$base/tmp DOTNET_CLI_HOME=$base/dotnet-home NUGET_PACKAGES=$base/nuget
export NUGET_HTTP_CACHE_PATH=$base/nuget-http NUGET_SCRATCH=$base/tmp NUGET_PLUGINS_CACHE_PATH=$base/nuget-plugins
export DOTNET_CLI_TELEMETRY_OPTOUT=1 DOTNET_NOLOGO=1 DOTNET_GENERATE_ASPNET_CERTIFICATE=false
export DOTNET_ADD_GLOBAL_TOOLS_TO_PATH=false DOTNET_CLI_WORKLOAD_UPDATE_NOTIFY_DISABLE=1
export MSBUILDDISABLENODEREUSE=1 DOTNET_CLI_USE_MSBUILD_SERVER=0 UseSharedCompilation=false
export XDG_DATA_HOME=$base/data DOTNET_CLI_UI_LANGUAGE=en BUILDX_CONFIG=$base/buildx GIT_TERMINAL_PROMPT=0
caffeinate -i -w $$ >/dev/null 2>&1 & # no sleep while this script runs

# step LOG MINUTES command...: runs with a time limit, a dot every 10 seconds. Sets $took.
step() {
  local log=$1 limit=$(($2 * 60)) start=$SECONDS next=10 rc
  shift 2
  "$@" >"$log" 2>&1 </dev/null &
  job=$!
  while kill -0 "$job" 2>/dev/null; do
    sleep 1
    took=$((SECONDS - start))
    if [ "$took" -ge "$next" ]; then printf .; next=$((next + 10)); fi
    if [ "$took" -ge "$limit" ]; then
      kill_tree "$job"
      echo "Stopped after $((limit / 60)) minutes." >>"$log"
      wait "$job" 2>/dev/null
      job=""; took=$((SECONDS - start)); echo
      return 124
    fi
  done
  wait "$job"; rc=$?
  job=""; took=$((SECONDS - start))
  [ "$next" -eq 10 ] || echo
  return "$rc"
}
failed() { # name, log
  bad=$((bad + 1))
  line FAILED "$1" "after $took s, last lines:"
  say "$(tail -25 "$2" | LC_ALL=C tr -d '\r\033' | sed 's/^/    | /')"
}
fetch() { # repository, folder
  echo "Downloading $1"
  step "$run/$2-clone.log" 10 git -c credential.helper= clone -q --depth 1 "https://github.com/HungGithubUser/$1.git" "$run/$2" && return 0
  failed "$2 download" "$run/$2-clone.log"
  return 1
}

echo
if [ "$has_git" = 0 ]; then
  line SKIPPED "rails sample" "needs git"
  line SKIPPED ".NET sample" "needs git"
else
  if [ "$has_docker" = 0 ]; then
    line SKIPPED "rails sample" "needs Docker running"
  elif fetch rails-payment-webhook-bugfix rails; then
    echo "Running the Rails sample in Docker"
    project=maccheck$$
    step "$run/rails.log" 30 docker compose -p "$project" -f "$run/rails/compose.yml" run --rm --build test
    rc=$?
    summary=$(grep -E '^[1-9][0-9]* runs, .* 0 failures, 0 errors' "$run/rails.log" | tail -1)
    if [ "$rc" -eq 0 ] && [ -n "$summary" ]; then line ok "rails sample" "$took s: $summary"; else failed "rails sample" "$run/rails.log"; fi
    compose_down
  fi

  if [ "$has_dotnet" = 0 ]; then
    line SKIPPED ".NET sample" "needs the .NET 10 SDK"
  elif fetch reliable-orders dotnet; then
    csproj=$run/dotnet/tests/EfConcurrency.Tests/EfConcurrency.Tests.csproj
    echo "Building the .NET sample"
    if ! step "$run/dotnet-build.log" 20 dotnet build "$csproj" --nologo -v q; then
      failed ".NET build" "$run/dotnet-build.log"
    else
      line ok ".NET build" "$took s"
      if [ "$has_docker" = 0 ]; then
        line SKIPPED ".NET tests" "need Docker running"
      else
        # The test library does not know every Docker program: tell it where Docker listens.
        if [ -z "${DOCKER_HOST:-}" ]; then
          host=$(limited 30 docker context inspect --format '{{.Endpoints.docker.Host}}' 2>/dev/null)
          case "$host" in unix://*) export DOCKER_HOST=$host TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock ;; esac
        fi
        echo "Running the .NET tests with a real PostgreSQL"
        step "$run/dotnet.log" 30 dotnet test "$csproj" --no-build --nologo
        rc=$?
        summary=$(grep -E 'Passed! .*Failed: +0, Passed: +[1-9]' "$run/dotnet.log" | tail -1 | sed 's/ - [^-]*\.dll.*//')
        if [ "$rc" -eq 0 ] && [ -n "$summary" ]; then line ok ".NET tests" "$took s: $summary"; else failed ".NET tests" "$run/dotnet.log"; fi
      fi
    fi
  fi
fi

if [ "$bad" -eq 0 ]; then end="RESULT: this Mac is ready."; else end="RESULT: $bad thing(s) missing or failed, see above."; fi
save "$end"
echo
echo "$end"
echo "Send this file, not the logs next to it: $result"
docker_note=""
[ "$has_git$has_docker" = 11 ] && docker_note=" Docker keeps the images it downloaded (ruby, postgres)."
echo "Finished with it? Delete the folder $base.$docker_note"
[ "$bad" -eq 0 ]
