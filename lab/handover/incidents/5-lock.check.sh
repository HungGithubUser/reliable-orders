#!/usr/bin/env bash
# Says "repaired" or "NOT repaired", and whether an order was doubled or lost.
exec bash "$(dirname "$0")/check.sh" 5
