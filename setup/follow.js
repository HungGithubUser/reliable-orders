// Prints the commands of HOW-TO.md exactly as written, one block per chapter.
const s = require('fs').readFileSync(process.argv[2], 'utf8');
console.log([...s.matchAll(/^## (.*)$|^```sh\n([\s\S]*?)^```/gm)].map(m => m[1] ? `echo "=== ${m[1]}"` : m[2]).join('\n'));
