// check.mjs <variant> <exit code of the tests> <log>: compares the RESULT lines with what the variant must show.
import { readFileSync } from 'node:fs';

const [variant, exitCode, file] = process.argv.slice(2);
const RUNS = 50;
const expected = ['F1a', 'F1b', 'F1c', 'F1d', 'F1e', 'F1f', 'F2a', 'F2b', 'F3', 'F4', 'F4b', 'F5', 'F6', 'F6b', 'F6c', 'F7', 'F7b', 'F7c', 'F7d', 'F8', 'G1', 'G2', 'G3', 'G4', 'G5', 'G6', 'G7', 'G8', 'G9'];
if (variant === 'all') expected.push('ALL');

const seen = new Map();
for (const line of readFileSync(file, 'utf8').split('\n')) {
  const m = /RESULT (\S+) .*?: wrong in (\d+) of (\d+) runs/.exec(line);
  if (m) seen.set(m[1], { wrong: Number(m[2]), runs: Number(m[3]) });
}

const problems = [];
for (const id of expected) {
  const result = seen.get(id);
  if (!result) { problems.push(`${id}: no RESULT line`); continue; }
  if (result.runs !== RUNS) problems.push(`${id}: ${result.runs} runs, not ${RUNS}`);
  const isFinding = id.startsWith('F');
  const mustFail = isFinding && variant === 'base';
  const mustPass = !isFinding || variant === 'all' || id.startsWith(variant);
  const state = result.wrong === 0 ? 'right' : result.wrong === result.runs ? 'wrong' : 'mixed';
  console.log(`TABLE ${variant} ${id} wrong ${result.wrong} of ${result.runs}${mustFail ? ' (must be wrong every time)' : mustPass ? ' (must be right every time)' : ' (not required)'}`);
  if (mustFail && state !== 'wrong') problems.push(`${id}: wrong in ${result.wrong} of ${result.runs}, expected every run`);
  if (mustPass && state !== 'right') problems.push(`${id}: wrong in ${result.wrong} of ${result.runs}, expected none`);
}
for (const id of seen.keys()) if (!expected.includes(id)) problems.push(`${id}: not expected`);
if (variant === 'all' && exitCode !== '0') problems.push(`the tests ended with code ${exitCode}`);
if (variant !== 'all' && exitCode === '0') problems.push('the tests ended with code 0, but some findings are not fixed in this variant');

console.log(problems.length ? `VERDICT ${variant}: FAIL\n${problems.join('\n')}` : `VERDICT ${variant}: PASS`);
process.exit(problems.length ? 1 : 0);
