# t3code-conductor

A Go server that speaks T3 Code's environment protocol to T3 Code's stock clients and runs every
thread on Conductor's REST API. Read the README first.

## Shape

- `internal/gateway/projection.go` and `items.go` are the pure core: a Conductor session and its
  transcript in, T3 shell rows and thread projections out. Most behaviour changes belong here.
- `hub.go` publishes: it rebuilds what clients see, compares it with what it last sent, and sends
  whole-entity updates. Anything removed goes out as a fresh snapshot, which clients treat as a
  reset. Every state change goes through `publishLocked`.
- `sync.go` polls Conductor; `commands.go` turns T3 commands into Conductor calls.
- `internal/rpc` is Effect RPC's JSON protocol. Every method in T3's RPC group must answer, since
  clients treat an unknown method as fatal: unserved streams stay silent, unserved calls die.
- Conductor is the source of truth. Keep the state file (`store.go`) to what Conductor cannot
  hold.

## Contracts

`contracts/` holds T3 Code's wire contracts for every client version the gateway supports
(`contracts/versions`, `contracts/conformance`), written by `tools/dump-contracts.ts`. Never
edit them by hand. Wire types in `internal/t3` are written from those schemas; the tests in
`internal/gateway` validate every frame against every version, so add a call there when you
serve a new method. Read field shapes from the schemas
(`gunzip -c contracts/conformance/<version>.json.gz`) rather than guessing them.

The fake Conductor (`internal/fakeconductor`) must behave as the real API does: its own prompt
ids, Conductor's message envelope and lifecycle events, idle before a turn starts. A fake kinder
than Conductor hid real bugs before. When Conductor surprises you, change the fake first.

To see what a real client asks for, run a T3 Code checkout's web app (`vp run dev`), add the
gateway (running against the fake) under Settings → Environments, use the app, and read the
gateway's "unhandled method" and "no such route" log lines.

## Working here

- Go comes from mise: `mise exec -- go test ./...`, `mise exec -- go vet ./...`.
- `go run ./tools/fakeconductor` serves an in-memory Conductor for trying the server against a
  real T3 client. Never point a dev run at a real Conductor account without asking.
- Tests drive the hub with `PollOnce` instead of timers; don't add sleeps.
- British English in prose and user-facing text.
