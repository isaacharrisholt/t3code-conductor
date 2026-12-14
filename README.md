# t3code-conductor

A small server that lets [T3 Code](https://github.com/pingdotgg/t3code) run threads on
[Conductor](https://conductor.build). It speaks T3 Code's environment protocol, so T3 Code's own
desktop, web and mobile apps pair with it like any other T3 server. Nothing in T3 Code is forked
or patched.

| T3 Code     | Conductor                                                              |
| ----------- | ---------------------------------------------------------------------- |
| environment | your Conductor account; only workspaces you created show              |
| project     | a Conductor project; it groups with your local checkout of the same repo |
| thread      | a session                                                              |
| worktree    | the session's workspace                                                |
| settle      | archive the session, and the workspace once all its sessions are settled |

Conductor holds the data. The server keeps only paired clients, read state and a few session
ids in a small JSON file.

This is an unofficial project, not affiliated with T3 Code or Conductor.

## Install

From a checkout, with [mise](https://mise.jdx.dev) providing Go:

```sh
git clone git@github.com:isaacharrisholt/t3code-conductor.git && cd t3code-conductor
mise exec -- go install .   # puts t3code-conductor in $(go env GOPATH)/bin
```

Pull and run the same command to update. Installing by module path
(`mise use -g go:github.com/isaacharrisholt/t3code-conductor@latest`) also works.

## Configure

The config lives at `~/.config/t3code-conductor/config.toml` (or `$XDG_CONFIG_HOME`). Copy
[`config.example.toml`](config.example.toml) there and add an API key from
[app.conductor.build/home/api-keys](https://app.conductor.build/home/api-keys).
`CONDUCTOR_API_KEY` works instead of `api_key`.

### Hiding sessions

Hide rules keep sessions out of T3 Code entirely, such as the ones an automated agent works in.
A session is hidden when any rule matches it, and a rule matches when every field it sets
matches. Matching ignores case. `section` matches the sections you made in Conductor; pinned
workspaces are matched by `pinned` instead.

```toml
# Everything in the "Archie" section.
[[hide]]
section = "Archie"

# Everything in any of your sections. Pinned workspaces still show.
[[hide]]
section = "*"

# Pinned workspaces.
[[hide]]
pinned = true

# Sessions whose title starts with "[bot]".
[[hide]]
title_prefix = "[bot]"

# Workspaces whose name starts with "nightly-", but only inside a section.
[[hide]]
section = "*"
workspace_prefix = "nightly-"
```

## Run

```sh
t3code-conductor
```

It prints a pairing link. In T3 Code, open **Settings → Environments → Add environment** and paste
the whole link. Each link works once; the server prints a new one after every pairing. Paired
clients stay paired across restarts.

It listens on `127.0.0.1:3780`. To pair your phone, set `listen` to an address the phone can reach,
such as your tailnet IP, and keep it off public networks. Pairing links are the only way in.

To reach it from anywhere, put an HTTPS proxy in front of it and set `public_url` to the address
clients use, so pairing links point there. With Tailscale Funnel:

```sh
tailscale funnel --bg --https=8443 http://127.0.0.1:3780
t3code-conductor --public-url https://my-machine.my-tailnet.ts.net:8443
```

Anyone who can reach it can try a pairing code, so only do this while the codes are the only way
in: each is 12 random characters, works once and lasts 15 minutes.

### T3 Connect

T3 Connect reaches the server from any network, through a Cloudflare tunnel T3 Connect
provisions. From a T3 Code client that is paired with the server by link and signed in to
T3 Connect, open **Settings → Environments**, choose this environment and turn on T3 Connect.
Your other devices signed in to the same T3 Connect account then see it.

- The server runs `cloudflared` itself. If none is installed, T3 Code offers to install the release
  it pins, which the server downloads into `~/.config/t3code-conductor/tools`. Set
  `T3CODE_CLOUDFLARED_PATH` to use another copy.
- `listen` must be a loopback address (the default) or `0.0.0.0`, since the tunnel connects to
  the server on `127.0.0.1`.
- The link survives restarts: the server rejoins its tunnel when it starts. Turning T3 Connect off
  in T3 Code unlinks it.
- The environment counts towards your T3 Connect plan's environment limit.
- Devices signed in through T3 Connect can use threads and see the link, but only a client paired
  by link can turn T3 Connect on or off.

Each Conductor workspace is a worktree in T3. In a project's new-thread draft, the branch
picker lists the project's workspaces as branches checked out in worktrees; pick one to start
another session in it. **New worktree** creates a Conductor workspace from the branch you pick,
and **Current checkout** one from the default branch. **Previous worktree** starts a session in
the last workspace used, reopening it if it was archived. Branches come from `git ls-remote` on your machine, so the
picker needs read access to the repository. When an HTTPS remote refuses, the server tries
the same repository over SSH.

## Models

The picker uses T3 Code's model names and controls for Claude, Codex, Cursor and Antigravity.
When Conductor offers two context sizes for a Claude model, choose the size under **Context
Window**. Existing threads keep their original size. Favourites, hidden models and model order
apply to the model across both sizes.

The gateway starts with a bundled catalogue and checks [Conductor's public API
description](https://api.conductor.build/v0/openapi.json) at startup and hourly. It uses
[T3 Code's manifest](https://raw.githubusercontent.com/pingdotgg/t3code/main/apps/server/src/provider/model-manifest.json)
and [Codex's model data](https://raw.githubusercontent.com/openai/codex/main/codex-rs/models-manager/models.json)
for names, defaults and supported options. These public requests use no account credentials.
If a source fails, the gateway keeps its last good data and retries after five minutes.
Connected clients receive updates automatically.

Conductor publishes the models its API accepts. Your account still needs access to the model
you choose, including a Gemini API key for Antigravity. Muse has no public model list.

## What works

- Threads, history (prompts, answers, reasoning, commands, file edits, other tools) and live turns,
  including turns an agent starts itself. Conductor has no push, so the server polls: every
  second for a working thread a client has open, every few seconds for the rest. A thread whose agent left
  work running in the background shows as waiting, as Conductor shows it working. For threads
  no client has opened, only the end of the transcript is read, for the sidebar.
- Sending, queueing while a turn runs (editable and cancellable until it sends), interrupting.
- Images and files attached to messages, including a new thread's first one. The server holds an
  upload until its message is sent, then hands it to Conductor, which puts it in the workspace
  for the agent. Unsent uploads are dropped after a week.
- New threads in a new or existing workspace, with effort and fast mode where supported.
  While Conductor prepares a new workspace, the thread shows its setup.
- Settling and unsettling, renaming, read state.
- Pins. A workspace in Conductor's Pinned section shows its threads pinned, and pinning a thread
  in T3 pins its workspace in Conductor, so every thread in it pins together. Unpinning leaves
  the workspace in no section. The order you give pins in T3 is kept in the state file.
- Model favourites, hidden models and model order, kept in the state file and shared by every
  client.

## What doesn't

T3 Code greys out what this server does not back. Conductor's API has no diffs, files,
terminals, branch pushes or approvals, so the changes panel, file browser, terminal and git
actions stay empty; the branch shows, with a clean working tree. Conductor's preview URLs and
workspace sleep have no place in T3 to go. A session keeps the model it started with. Sessions cannot be deleted,
forked, rolled back or snoozed. A thread whose workspace was archived more than two days ago
drops out of T3's settled list, which keeps the server from reading the thousands an automated
agent can leave behind. Settings that configure T3's own server (providers, worktrees,
background work, usage sources) are refused with a message, since the gateway has none of those.

## T3 Code versions

T3 Code's clients decode the server's messages with their own copy of T3's wire contracts, so
the server is checked against each client version it supports: today v0.1.9, v0.1.12 and
upstream `main` (see `contracts/methods.json`). The tests check every message the server sends
against all of them. To add a version, for example when T3 Code ships a new release:

```sh
git clone --branch <tag> https://github.com/pingdotgg/t3code ../t3code-<tag>
(cd ../t3code-<tag> && vp i)
node tools/dump-contracts.ts ../t3code-<tag> <tag>
mise exec -- go test ./...
```

Then fix what fails. To drop a version, delete its files in `contracts/versions` and
`contracts/conformance`, then run the script again for any remaining version.

A client newer than every version here can still call something the server has never heard
of. A subscription it does not know stays silent rather than failing, and the server logs each
method it does not serve, once per run.

## Development

To update the bundled fallback from the public sources, run
`mise exec -- go generate ./internal/gateway`. The model lists in Conductor's OpenAPI document
are in the description of session creation. If that format changes, check the gateway log for
refresh failures. Runs against the fake use the bundled catalogue and skip the public requests.

```sh
mise exec -- go test ./...
mise exec -- go run ./tools/fakeconductor &          # an in-memory Conductor with sample data
CONDUCTOR_API_KEY=test-key CONDUCTOR_API_URL=http://127.0.0.1:3790 mise exec -- go run . --verbose
```

## Licence

Apache 2.0; see [`LICENSE`](LICENSE). Parts derived from T3 Code, which is MIT-licensed
(Copyright (c) T3 Tools Inc.), are listed in [`NOTICE`](NOTICE) with T3 Code's licence.
