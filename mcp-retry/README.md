# One MCP tool call, three orders

An MCP client calls a tool once. The tool needs 12 seconds and then saves one order in PostgreSQL. Between the tests only the `HttpClient` under the MCP client changes.

Article with the full table: [PAGE]

## Run it

You need Docker and the .NET 10 SDK. No AI model, no key.

```sh
cd mcp-retry
dotnet test --logger "console;verbosity=detailed"
```

About two minutes. Look for the five `RESULT` lines:

| Test | You see |
|---|---|
| Plain `HttpClient` | 1 POST, 1 order, success |
| Standard resilience handler, protocol 2025-11-25 | 1 POST, 1 order, success |
| Standard resilience handler, protocol 2026-07-28 | 3 POST, 3 orders, timeout after 30 s |
| Repair 1: operation key with a unique index | 3 POST, 1 order, timeout after 30 s |
| Repair 2: retries off for POST | 1 POST, 1 order, timeout after 10 s |

Both behaviours are intended: the handler retries every HTTP method after 10 seconds, and for protocol 2026-07-28 the server sends its response headers with the first message. The test shows how they combine.

## Versions

ModelContextProtocol.AspNetCore 2.5.0, Microsoft.Extensions.Http.Resilience 11.1.0, Npgsql 10.0.4, PostgreSQL 17, .NET 10. Measured on 25 December 2026. It says nothing about other versions.

## Limits

- Client and server run in one process, over real HTTP on localhost.
- One call per test here. The article's numbers come from 60 calls per case.
- The retry delay is partly random: 2 or 4 requests are possible, and the test accepts any number above 1.
- No Aspire project and no model were tested.
- The tool ignores cancellation.

Code and text were made with AI tools. Everything is invented for the test; it is not client work.

MIT licence, see [LICENSE](LICENSE).
