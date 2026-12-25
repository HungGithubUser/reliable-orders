// Takes the commands out of a README and runs them in the order printed, as somebody with a fresh clone would.
//   node cold.js <clone folder> <results folder> <plan.json> <job>        add --list to only print the commands
const { spawn } = require('child_process');
const fs = require('fs'), path = require('path');
const [root, out, planFile, job] = process.argv.slice(2);
const list = process.argv.includes('--list');
const plan = JSON.parse(fs.readFileSync(planFile, 'utf8'))[job];
const CMD = /^(docker|dotnet|node|git|npm|curl|cd|[A-Z_]+=\S+ dotnet)\b/;
const strip = (s) => s.replace(/\x1b\[[0-9;?]*[A-Za-z]|\x1b[()][A-Z0-9]|\x1b[=>]/g, '').replace(/\r+\n/g, '\n');

function extract(md) {
  const items = []; let fence = null, line = 0;
  for (const raw of md.split(/\r?\n/)) {
    line++;
    const f = raw.match(/^\s*```(\w*)/);
    if (f && !fence) { fence = { lang: f[1], lines: [], line: line + 1 }; continue; }
    if (f) {
      const first = fence.lines.find((l) => l.trim()) || '';
      if (['', 'bash', 'sh'].includes(fence.lang)) {
        if (CMD.test(first.trim())) fence.lines.forEach((l, i) => { if (CMD.test(l.trim())) items.push({ type: 'cmd', cmd: l.trim(), line: fence.line + i }); });
        else items.push({ type: 'expect', text: fence.lines, line: fence.line });
      }
      fence = null; continue;
    }
    if (fence) { fence.lines.push(raw); continue; }
    for (const m of raw.matchAll(/`([^`]+)`/g)) if (CMD.test(m[1]) && /\s/.test(m[1])) items.push({ type: 'cmd', cmd: m[1], line, inline: true });
  }
  return items;
}

let cwd = path.resolve(root); const background = [];
function run(cmd, n, { timeout = 3600, wait } = {}) {
  return new Promise((done) => {
    const pwdFile = path.resolve(out, 'pwd'), script = path.resolve(out, `${n}.sh`);
    fs.writeFileSync(script, `stty cols 180 rows 50\ncd '${cwd}'\n${cmd}\nrc=$?\npwd > '${pwdFile}'\nexit $rc\n`);
    const env = { ...process.env, TERM: 'xterm' };
    for (const k of Object.keys(env)) if (/^(CI|GITHUB_|RUNNER_|ACTIONS_)/.test(k)) delete env[k];
    const t0 = Date.now(); let text = '', finished = false;
    const p = spawn('script', ['-qefc', `bash '${script}'`, '/dev/null'], { env, stdio: ['pipe', 'pipe', 'pipe'], detached: true });
    const end = (code) => {
      if (finished) return; finished = true; clearTimeout(timer);
      if (fs.existsSync(pwdFile) && !wait) cwd = fs.readFileSync(pwdFile, 'utf8').trim();
      done({ code, secs: Math.round((Date.now() - t0) / 100) / 10, get text() { return strip(text); } });
    };
    const kill = () => { try { process.kill(-p.pid, 'SIGTERM'); } catch {} };
    const timer = setTimeout(() => { kill(); end('timeout'); }, timeout * 1000);
    const add = (d) => { text += d; if (wait && strip(text).includes(wait)) end('running'); };
    p.stdout.on('data', add); p.stderr.on('data', add); p.on('close', (c) => end(c));
    if (wait) background.push(kill);
  });
}

(async () => {
  const only = plan.only && new RegExp(plan.only), skip = (plan.skip || []).map((s) => new RegExp(s));
  const all = extract(fs.readFileSync(path.join(root, 'README.md'), 'utf8'));
  const items = [...(plan.before || []).map((cmd) => ({ type: 'cmd', cmd, extra: true })),
    ...all.filter((i) => i.type === 'expect' || !only || only.test(i.cmd)),
    ...(plan.after || []).map((cmd) => ({ type: 'cmd', cmd, extra: true }))];
  if (!list) fs.mkdirSync(out, { recursive: true });
  const rows = []; let n = 0, last = null;
  for (const item of items) {
    const where = item.extra ? 'extra check, not in the README' : `README line ${item.line}`;
    if (item.type === 'expect') {
      if (!last) continue;
      const got = last.text.split('\n').map((l) => l.trim());
      const want = item.text.map((l) => l.trim()).filter(Boolean), missing = want.filter((l) => !got.includes(l));
      console.log(`EXPECTED (${where}): ${want.length - missing.length} of ${want.length} lines found${missing.map((m) => '\n  not in the output: ' + m).join('')}`);
      rows.push(`| | output shown at line ${item.line} | ${missing.length ? 'DIFFERENT' : 'equal'} | |`); continue;
    }
    if (!item.extra && (skip.some((s) => s.test(item.cmd)) || (plan.skipLines || []).includes(item.line))) { console.log(`SKIPPED (${where}): ${item.cmd}`); last = null; continue; }
    let cmd = item.cmd; for (const [a, b] of plan.replace || []) cmd = cmd.split(a).join(b);
    n++;
    if (list) { console.log(`${n} (${where}): ${cmd}`); last = null; continue; }
    const bg = (plan.background || []).find((b) => cmd.startsWith(b.starts));
    const r = await run(cmd, n, bg ? { wait: bg.wait, timeout: 600 } : { timeout: plan.timeout });
    last = r; fs.writeFileSync(path.join(out, `${n}.txt`), `$ ${cmd}\n${r.text}\nexit ${r.code}, ${r.secs} s\n`);
    console.log(`::group::${n} (${where}) exit ${r.code}, ${r.secs} s: ${cmd}\n${r.text}\n::endgroup::`);
    rows.push(`| ${n} | \`${cmd.replace(/\|/g, '\\|').slice(0, 170)}\` (${where}) | ${r.code} | ${r.secs} |`);
  }
  if (list) return;
  const table = `| # | command | exit | seconds |\n|---|---|---|---|\n${rows.join('\n')}\n`;
  console.log(table); fs.writeFileSync(path.join(out, 'summary.md'), table);
  if (process.env.GITHUB_STEP_SUMMARY) fs.appendFileSync(process.env.GITHUB_STEP_SUMMARY, table);
  background.forEach((k) => k()); process.exit(0);
})();
