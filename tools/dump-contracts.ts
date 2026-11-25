// Writes T3 Code's wire contracts at one upstream checkout into contracts/, so the gateway can
// be checked against every client version it supports:
//   versions/<tag>.json            that version's RPC methods, and whether each streams
//   conformance/<tag>.json.gz      one JSON Schema document for its payloads, results and errors
//   methods.json                   every method of every version (the gateway embeds this)
//
// Usage, with a checkout of pingdotgg/t3code at the tag and its dependencies installed:
//   node tools/dump-contracts.ts <t3code checkout> <tag>
// To stop supporting a version, delete its two files and run the script again for any version.
import { execFileSync } from "node:child_process";
import { mkdirSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import { gzipSync } from "node:zlib";

const [checkout, tag] = process.argv.slice(2);
if (!checkout || !tag) throw new Error("usage: node tools/dump-contracts.ts <t3code checkout> <tag>");
const out = new URL("../contracts/", import.meta.url);
mkdirSync(new URL("versions/", out), { recursive: true });
mkdirSync(new URL("conformance/", out), { recursive: true });

const effect = `${checkout}/packages/contracts/node_modules/effect/dist`;
const contracts = await import(`${checkout}/packages/contracts/src/index.ts`);
const Schema = await import(`${effect}/Schema.js`);
const RpcSchema = await import(`${effect}/rpc/RpcSchema.js`);

const fields: Record<string, unknown> = {};
const methods: Record<string, { stream: boolean }> = {};

for (const [name, rpc] of contracts.WsRpcGroup.requests) {
  const stream = RpcSchema.isStreamSchema(rpc.successSchema);
  methods[name] = { stream };
  fields[`rpc:${name}:payload`] = rpc.payloadSchema;
  fields[`rpc:${name}:success`] = stream ? rpc.successSchema.success : rpc.successSchema;
  fields[`rpc:${name}:error`] = stream
    ? Schema.Union([rpc.successSchema.error, rpc.errorSchema])
    : rpc.errorSchema;
}

const http: Record<string, { method: string; path: string }> = {};
for (const [groupName, group] of Object.entries(contracts.EnvironmentHttpApi.groups)) {
  for (const [endpointName, endpoint] of Object.entries((group as any).endpoints)) {
    const e = endpoint as any;
    http[`${groupName}.${endpointName}`] = { method: e.method, path: e.path };
    const successes = [...e.success];
    if (successes.length > 0) {
      fields[`http:${groupName}.${endpointName}:success`] =
        successes.length === 1 ? successes[0] : Schema.Union(successes);
    }
  }
}

// Stream items wrapped in compact-id transforms dump as `unknown`; their parts dump in full.
for (const name of [
  "OrchestrationV2ThreadProjection",
  "OrchestrationV2DomainEvent",
  "OrchestrationV2Command",
]) {
  if (contracts[name]) fields[`schema:${name}`] = contracts[name];
}

const sorted = <T>(record: Record<string, T>) =>
  Object.fromEntries(Object.entries(record).sort(([a], [b]) => a.localeCompare(b)));
const commit = execFileSync("git", ["-C", checkout, "rev-parse", "HEAD"]).toString().trim();
writeFileSync(
  new URL(`versions/${tag}.json`, out),
  JSON.stringify({ tag, commit, methods: sorted(methods), http: sorted(http) }, null, 2) + "\n",
);
const document = Schema.toJsonSchemaDocument(Schema.Struct(fields as any));
writeFileSync(new URL(`conformance/${tag}.json.gz`, out), gzipSync(JSON.stringify(document), { level: 9 }));

// Merge every version's methods: a method streams if it streams in any version.
const versions: Array<{ tag: string; commit: string }> = [];
const all: Record<string, { stream: boolean }> = {};
for (const file of readdirSync(new URL("versions/", out)).sort()) {
  const version = JSON.parse(readFileSync(new URL(`versions/${file}`, out), "utf8"));
  versions.push({ tag: version.tag, commit: version.commit });
  for (const [name, m] of Object.entries(version.methods as Record<string, { stream: boolean }>)) {
    all[name] = { stream: (all[name]?.stream ?? false) || m.stream };
  }
}
writeFileSync(
  new URL("methods.json", out),
  JSON.stringify({ versions, methods: sorted(all) }, null, 2) + "\n",
);
console.log(`${tag} (${commit.slice(0, 10)}): ${Object.keys(methods).length} RPC methods; ${versions.length} versions in all`);
