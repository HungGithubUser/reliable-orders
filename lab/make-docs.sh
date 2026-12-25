#!/usr/bin/env bash
# The lab tool sends no .md files. This puts the pages of handover/ in docs.json, so that the lab machine gets the whole folder. Run it before every push.
cd "$(dirname "$0")" && node -e '
const fs = require("fs"), path = require("path"), out = {};
(function walk(d) { for (const f of fs.readdirSync(d)) { const p = d + "/" + f; if (fs.statSync(p).isDirectory()) walk(p); else if (f.endsWith(".md")) out[p] = fs.readFileSync(p, "utf8"); } })("handover");
fs.writeFileSync("docs.json", JSON.stringify(out, null, 1) + "\n"); console.log(Object.keys(out).join("\n"));'
