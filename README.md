# Sample: check of one AI integration in TypeScript

This branch belongs to a sample report of Reliable Backend. It is kept apart from the `main` branch of this repository and has nothing to do with the order service there.

**It is an invented example, not a client's system and not a real company.** AI tools wrote the service, the stand-in for the planning system, the tests, the fixes and the report. No AI model is called: the assistant's answers in the tests are invented.

## What is here

- `service/`: a small service (Node.js 24, Fastify, zod, PostgreSQL). A customer chats, an AI assistant calls the tool `book_visit`, and the code books a technician visit in an older planning system over HTTP. This is the code as it was checked, with its faults.
- `service/test/`: one test file for each finding (F1 to F8) and `good.test.ts` for what already works (G1 to G9). `test/support/planningStandIn.ts` stands in for the planning system.
- `fixes/`: the smallest fix for each finding (`F1.patch` to `F8.patch`), all of them together (`all.patch`), and one extra test for the code with all fixes (`all.test.ts`).
- `check.sh`, `check.mjs`, `.github/workflows/check.yml`: run one version of the code (as it was, with one fix, with all fixes) and compare the results with what that version must show.

## Run it

You need Git, Node.js 24 and an empty PostgreSQL 17 database. The tests delete and create their tables.

```
git clone -b sample-ai-check https://github.com/HungGithubUser/reliable-orders.git
cd reliable-orders/service
npm ci
export DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres
RUNS=50 LOG_LEVEL=silent npm test
```

Each test forces its situation `RUNS` times and prints one line: `RESULT <situation>: wrong in <n> of <RUNS> runs`. On the code as it was, the F tests fail and the G tests pass.

To see a fix work, apply it and test again:

```
patch -p1 < ../fixes/F1.patch
RUNS=50 LOG_LEVEL=silent npm test
patch -R -p1 < ../fixes/F1.patch
```

With `all.patch`, copy `../fixes/all.test.ts` to `test/` first. Then every test passes.

`bash check.sh base`, `bash check.sh F1` … `bash check.sh all` (from the root of the branch) do these steps and end with `VERDICT <version>: PASS` or `FAIL`. The workflow runs all ten versions on GitHub's machines.

## Limits

The tests show what this code does when a situation happens, not how often it happens. No real AI model and no real planning system were used. The fixes are the smallest ones that make the tests pass; the report says what each of them does not cover.
