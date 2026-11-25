// Writes T3 Code's wire contracts at a tagged upstream checkout into contracts/:
//   methods.json                 every RPC method, and whether it streams (the gateway embeds it)
//   conformance/schemas.json.gz  one JSON Schema document for every payload, result and error,
//                                which the conformance tests check the gateway's output against
//
// Usage, with a checkout of pingdotgg/t3code at the tag and its dependencies installed:
//   node tools/dump-contracts.ts <t3code checkout> <tag>
import { execFileSync } from "node:child_process";
import { writeFileSync } from "node:fs";
import { gzipSync } from "node:zlib";

const [checkout, tag] = process.argv.slice(2);
if (!checkout || !tag) throw new Error("usage: node tools/dump-contracts.ts <t3code checkout> <tag>");
const out = new URL("../contracts/", import.meta.url);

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

for (const [groupName, group] of Object.entries(contracts.EnvironmentHttpApi.groups)) {
  for (const [endpointName, endpoint] of Object.entries((group as any).endpoints)) {
    const successes = [...(endpoint as any).success];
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
  fields[`schema:${name}`] = contracts[name];
}

const commit = execFileSync("git", ["-C", checkout, "rev-parse", "HEAD"]).toString().trim();
const sorted = Object.fromEntries(Object.entries(methods).sort(([a], [b]) => a.localeCompare(b)));
writeFileSync(
  new URL("methods.json", out),
  JSON.stringify({ tag, commit, methods: sorted }, null, 2) + "\n",
);
const document = Schema.toJsonSchemaDocument(Schema.Struct(fields as any));
writeFileSync(new URL("conformance/schemas.json.gz", out), gzipSync(JSON.stringify(document), { level: 9 }));
console.log(`${tag} (${commit.slice(0, 10)}): ${Object.keys(methods).length} RPC methods`);
