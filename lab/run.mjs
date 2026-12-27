// node run.mjs <workdir> <outdir> <raw|full> : saves every output as a file; nothing is judged here.
import { spawnSync, spawn } from "node:child_process";
import { readFileSync, writeFileSync, mkdirSync } from "node:fs";
import path from "node:path";
const [W, O, mode] = process.argv.slice(2);
const cases = JSON.parse(readFileSync(new URL("./cases.json", import.meta.url)));
const sh = (cmd, cwd) => { const r = spawnSync("bash", ["-c", "( " + cmd + " ) 2>&1"], { cwd, encoding: "utf8", maxBuffer: 1 << 28, timeout: 600000 }); return { out: r.stdout ?? "", code: r.status }; };
for (const k of ["CI", "GITHUB_ACTIONS"]) delete process.env[k]; // as on a developer's own computer
const meta = {};
const save = (id, name, text) => { mkdirSync(path.join(O, id), { recursive: true }); writeFileSync(path.join(O, id, name + ".txt"), text ?? ""); };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function mcp(bundle, cwd, env) {
  const child = spawn(process.execPath, [path.join(bundle, "server.mjs"), "--agent", "claude-code"], { cwd, env, stdio: ["pipe", "pipe", "ignore"] });
  let buf = "", id = 0; const wait = new Map();
  child.stdout.on("data", (d) => { buf += d; let i; while ((i = buf.indexOf("\n")) >= 0) { const l = buf.slice(0, i); buf = buf.slice(i + 1); if (!l.trim()) continue; const m = JSON.parse(l); if (wait.has(m.id)) { wait.get(m.id)(m); wait.delete(m.id); } } });
  const req = (method, params) => new Promise((res) => { const i = ++id; wait.set(i, res); setTimeout(() => res({ error: { message: "timeout" } }), 600000).unref(); child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id: i, method, params }) + "\n"); });
  return { child, async open() { await req("initialize", { protocolVersion: "2025-06-18", capabilities: {}, clientInfo: { name: "lab", version: "0" } }); child.stdin.write('{"jsonrpc":"2.0","method":"notifications/initialized"}\n'); return (await req("tools/list", {})).result; },
    async call(name, args, session) { const m = await req("tools/call", { name, arguments: args, _meta: { sessionId: session } }); return m.error ? "ERROR " + m.error.message : (m.result.content ?? []).map((p) => p.text ?? "").join("\n"); } };
}

for (const c of cases) {
  const cwd = path.join(W, c.dir), m = (meta[c.id] = { cmd: c.cmd });
  const raw = sh(c.cmd, cwd); m.rawExit = raw.code; save(c.id, "raw", raw.out);
  if (mode === "raw") continue;
  // rtk: the command its hook would run instead
  const rw = spawnSync("rtk", ["rewrite", "--", c.cmd], { cwd, encoding: "utf8" });
  m.rtkCmd = rw.stdout.trim() || null; m.rtkRewriteExit = rw.status;
  if (m.rtkCmd) {
    const r = sh(m.rtkCmd, cwd); m.rtkExit = r.code; save(c.id, "rtk", r.out);
    const hints = [...new Set(r.out.match(/rtk recall [0-9a-f]+/g) ?? [])]; m.recalls = hints; if (hints.length) save(c.id, "rtk-recall", hints.map((h) => sh(h, cwd).out).join("\n")); // every pointer it prints
  }
  if (c.manual) { const r = sh(c.manual, cwd); m.manual = c.manual; m.manualExit = r.code; save(c.id, "rtk-manual", r.out); }
  // context-mode: the hook as Claude Code calls it, own home folder per case
  const bundle = process.env.CM, home = path.join(O, "..", "cmhome", c.id); mkdirSync(home, { recursive: true });
  const env = { PATH: process.env.PATH, HOME: home, CLAUDE_PROJECT_DIR: cwd, NO_COLOR: "1" };
  for (const v of ["as-is", "exit0"]) {
    const session = "lab-" + c.id + "-" + v, base = { session_id: session, transcript_path: path.join(home, "t.jsonl"), cwd, permission_mode: "default" };
    const hook = (p) => { const r = spawnSync(process.execPath, [path.join(bundle, "hook.mjs"), "--agent", "claude-code"], { cwd, env, input: JSON.stringify({ ...base, ...p }), encoding: "utf8" }); return r.stdout ?? ""; };
    const start = hook({ hook_event_name: "SessionStart", source: "startup" }); if (v === "as-is") save(c.id, "cm-start", start);
    hook({ hook_event_name: "UserPromptSubmit", prompt: c.ask });
    const input = { command: c.cmd }, id = "toolu_lab_" + v;
    if (v === "as-is") save(c.id, "cm-pre", hook({ hook_event_name: "PreToolUse", tool_name: "Bash", tool_input: input, tool_use_id: id }));
    if (v === "exit0" && raw.code === 0) continue; // same as as-is
    const failed = v === "as-is" && raw.code !== 0;
    const o = hook(failed ? { hook_event_name: "PostToolUseFailure", tool_name: "Bash", tool_input: input, tool_use_id: id, error: "Exit code " + raw.code + "\n" + raw.out, is_interrupt: false }
      : { hook_event_name: "PostToolUse", tool_name: "Bash", tool_input: input, tool_use_id: id, duration_ms: 900, tool_response: { stdout: raw.out, stderr: "", interrupted: false, isImage: false, noOutputExpected: false } });
    save(c.id, "cm-" + v + "-hook", o);
    let seen = raw.out, replaced = false;
    try { const u = JSON.parse(o).hookSpecificOutput?.updatedToolOutput; if (u !== undefined) { replaced = true; seen = typeof u === "string" ? u : (u.stdout ?? "") + (u.stderr ?? ""); } } catch {}
    m["cm-" + v] = { event: failed ? "PostToolUseFailure" : "PostToolUse", replaced }; save(c.id, "cm-" + v, seen);
    if (replaced) {
      await sleep(3000);
      const s = mcp(bundle, cwd, env); const tools = await s.open(); if (c.id === "git-log") save(c.id, "cm-tools", JSON.stringify(tools));
      const call = seen.match(/ctx_search\((\{queries:.*?\})\)/);
      if (call) { try { const a = Function("return (" + call[1] + ")")(); m["cm-" + v].search = a; save(c.id, "cm-" + v + "-search", await s.call("ctx_search", a, session)); 
        save(c.id, "cm-" + v + "-own-query", await s.call("ctx_search", { queries: [c.q], source: a.source }, session));
        let all = "", off = 0, pages = 0; // read everything back in order, page after page, as the tool's "More:" line says
        for (;;) { const t = await s.call("ctx_search", { queries: [""], source: a.source, scope: "worktree", ...(off ? { offset: off } : {}) }, session); all += t + "\n"; pages++; const n = t.match(/More: ctx_search\(.*offset:(\d+)\}\)\s*$/); if (!n || +n[1] <= off || pages > 40) break; off = +n[1]; }
        m["cm-" + v].pages = pages; save(c.id, "cm-" + v + "-ordered", all); } catch (e) { m["cm-" + v].searchError = String(e); } }
      s.child.kill();
    }
  }
  const s = mcp(bundle, cwd, env); await s.open();
  save(c.id, "cm-execute", await s.call("ctx_execute", { language: "shell", code: c.cmd, intent: c.ask }, "lab-x-" + c.id)); s.child.kill();
  // graphify's search hook on the same command: does it change anything?
  if (process.env.GF) { const g = spawnSync("graphify", ["hook-guard", "search"], { cwd, encoding: "utf8", input: JSON.stringify({ session_id: "lab", cwd, hook_event_name: "PreToolUse", tool_name: "Bash", tool_input: { command: c.cmd } }) }); save(c.id, "graphify-hook", g.stdout); }
}
writeFileSync(path.join(O, "meta.json"), JSON.stringify(meta, null, 1));
