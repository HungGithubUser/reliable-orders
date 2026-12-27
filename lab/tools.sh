#!/usr/bin/env bash
# Fetches the four tools at fixed versions. GitHub's machine only.
set -euxo pipefail
T=$1; mkdir -p "$T/bin"; cd "$T"
curl -fsSLO https://github.com/rtk-ai/rtk/releases/download/v1.4.0/rtk-x86_64-unknown-linux-musl.tar.gz
echo "de84bd34266d0bcf78b7a33c94e603611ad29df3eacf8cc24cec411466d141c9  rtk-x86_64-unknown-linux-musl.tar.gz" | sha256sum -c
tar xzf rtk-*.tar.gz -C bin; find bin -name rtk -type f -exec cp -n {} bin/rtk \; || true; chmod +x bin/rtk; bin/rtk --version
git clone -q --depth 1 -b v2.2.25 https://github.com/mksglu/context-mode cm; git -C cm rev-parse HEAD
git clone -q --depth 1 -b v7.1.0 https://github.com/obra/superpowers sp; git -C sp rev-parse HEAD
python3 -m venv gf; gf/bin/pip install -q graphifyy==0.9.134; ln -s "$T/gf/bin/graphify" bin/graphify; bin/graphify --version || true
