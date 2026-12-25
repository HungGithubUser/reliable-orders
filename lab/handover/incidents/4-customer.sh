#!/usr/bin/env bash
# A new customer orders, but is not in our list. A stranger writes too.
set -euo pipefail
source "$(dirname "$0")/../system/common.sh"
mail C1 C2; status_is C1 person; status_is C2 person
