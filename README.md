Unreviewed experiment, kept apart from main. Reviewed tests are on the main branch.

A stock bug in a Node.js/TypeScript shop back end (Express, Prisma, PostgreSQL), fixed with a test that proves it.
The workflow fetches an MIT-licensed example shop at a fixed commit and applies `setup/start.patch`, which takes out a
status check. The original project has that check and does not have this bug. `delivery/` holds the fix and how to run it.
