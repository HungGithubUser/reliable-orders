source ${0:A:h}/lib.sh
if [[ $OSTYPE == darwin* ]]; then URL="postgresql://$USER@localhost:5432"; PSQL=(psql -h localhost -d); else URL="postgresql://postgres:example@127.0.0.1:5432"; PSQL=(docker exec -i db psql -U postgres -d); fi
node --version; npm --version
for v in 6 7; do
  work node$v; mkdir -p prisma/migrations/0001_init test
  print '{ "name":"shop","version":"1.0.0","private":true,"scripts":{"test":"jest"} }' > package.json
  npm install --silent -D jest@30 prisma@$v dotenv; npm install --silent @prisma/client@$v
  if [[ $v == 6 ]]; then
    print 'generator client {\n  provider = "prisma-client-js"\n}\ndatasource db {\n  provider = "postgresql"\n  url = env("DATABASE_URL")\n}' > prisma/schema.prisma
  else
    print 'generator client {\n  provider = "prisma-client-js"\n}\ndatasource db {\n  provider = "postgresql"\n}' > prisma/schema.prisma
    print 'import { defineConfig, env } from "prisma/config";\nexport default defineConfig({ schema: "prisma/schema.prisma", datasource: { url: env("DATABASE_URL") } });' > prisma.config.ts
  fi
  print 'model Booking {\n  id Int @id @default(autoincrement())\n  seat Int\n}' >> prisma/schema.prisma
  print 'provider = "postgresql"' > prisma/migrations/migration_lock.toml
  print 'CREATE TABLE "Booking" ("id" SERIAL PRIMARY KEY, "seat" INTEGER NOT NULL);' > prisma/migrations/0001_init/migration.sql
  cat > test/a.test.js <<'X'
const real = process.env.TEST_DATABASE_URL ? test : test.skip;
test('adds', () => { console.log('NOISE from the app'); expect(1 + 1).toBe(2); });
real('real database', () => { expect(process.env.TEST_DATABASE_URL).toMatch(/^postgres/); });
X
  run npm-ci-$v 'rm -rf node_modules && npm ci' 8
  run prisma-generate-nourl-$v 'unset DATABASE_URL; npx prisma generate'
  run prisma-generate-$v "export DATABASE_URL=$URL/shop$v; npx prisma generate"
  run prisma-deploy-$v "export DATABASE_URL=$URL/shop$v; npx prisma migrate deploy"
  run prisma-table-$v "$PSQL shop$v -c '\\d \"Booking\"'"
done
run jest-silent 'npx jest --silent; npx jest --silent 2>&1 | grep -c NOISE'
run npm-test-silent 'npm test --silent 2>&1 | grep -c NOISE'
run npm-test-dash-silent 'npm test -- --silent 2>&1 | grep -c NOISE'
run test-url "TEST_DATABASE_URL=$URL/shop7 npx jest --silent"
run npm-ci-mismatch 'npm pkg set dependencies.left-pad=1.3.0; npm ci' 6
run npm-ci-nolock 'rm package-lock.json; npm ci' 6
