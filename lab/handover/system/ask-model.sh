#!/usr/bin/env bash
# Stand-in for the AI: gives a saved answer for a known email, and "other" for any other text. It is down while the file "down" exists.
if [ -e /model/down ]; then echo "AI service: connection refused" >&2; exit 1; fi
cat "/model/answers/$(sha256sum | cut -c1-16).json" 2>/dev/null || echo '{"kind":"other","orders":[],"other_requests":[]}'
