#!/usr/bin/env bash
# Reads one email from standard input and prints the answer of the model.
# Uses the Claude Code command line, which must be installed and signed in. The model gets no tools and an empty folder.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
system="$(cat "$here/prompt.txt")
$(grep -oE '"code": "[^"]*", +"name": "[^"]*"' "$here/../data/products.json" | sed -E 's/"code": "([^"]*)", +"name": "([^"]*)"/\1: \2/; s/, (roll|pair|pack)$//')"
empty=$(mktemp -d); trap 'rm -rf "$empty"' EXIT; cd "$empty"
claude -p --model "${MODEL:-haiku}" --effort low --system-prompt "$system" --tools "" --restricted --safe-mode \
  --strict-mcp-config --no-chrome --disable-slash-commands --permission-prompts none --no-session-persistence \
  --output-format "${OUTPUT_FORMAT:-text}"
