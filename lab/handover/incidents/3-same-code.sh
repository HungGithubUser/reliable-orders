#!/usr/bin/env bash
# Somebody adds a product whose code is the same as another one after 8 characters: GLOVE-XL-W and GLOVE-XL.
set -euo pipefail
source "$(dirname "$0")/../system/common.sh"
f=$live/data/products.json
sed 's/^.*"GLOVE-XL".*$/&\n  { "code": "GLOVE-XL-W",   "name": "Work gloves, winter, size XL, pair",     "perBox": 12, "countedIn": "box",   "usualMax": 20 },/' "$f" > /srv/model/products.json
jq -e 'any(.code == "GLOVE-XL-W")' /srv/model/products.json >/dev/null
sudo cp /srv/model/products.json "$f"; rm /srv/model/products.json
compose restart worker
mail P1 P2; status_is P1 person; status_is P2 person
