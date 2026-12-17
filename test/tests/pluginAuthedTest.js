// The write policy plugin gets the key a connection authenticated as (NIP-42)
// for every event published on that connection, not only for NIP-70
// protected events, and gets no key before AUTH.
import os from "node:os";
import path from "node:path";
import { finalizeEvent } from "@nostr/tools";
import { writeConfig, runRelaySuite, config } from "../utils/relay.js";
import ids from "../utils/dummyIds.json" with { type: "json" };
import { hexToBytes, signEvent } from "../utils/events.js";

const workDir = path.join(os.tmpdir(), "strfry-tests");
const relayDbDir = path.join(workDir, "plugin-authed-db");
const relayCfgPath = path.join(workDir, "pluginAuthed.conf");
const relayPort = 40571;
const plugin = path.resolve("test/plugins/echoAuthed.js");

let counter = 0;

const pass = (msg) => console.log(`Pass: ${msg}`);

function expect(cond, msg) {
  if (!cond) throw new Error(msg);
}

function relayConfig() {
  return config(relayDbDir, relayPort).replace(
    "numThreads {",
    `writePolicy {\n    plugin = "${plugin}"\n  }\n\n  numThreads {`,
  );
}

function eventFrom(who, tags = []) {
  return finalizeEvent(
    {
      kind: 1,
      created_at: Math.floor(Date.now() / 1000),
      tags,
      content: `plugin authed test ${counter++}`,
    },
    hexToBytes(ids[who].sec),
  );
}

async function publish(client, event) {
  client.send(["EVENT", event]);
  return await client.collectUntil((m) => m[0] === "OK" && m[1] === event.id, 5_000);
}

async function testNothingBeforeAuth({ client }) {
  for (const who of [0, 1]) {
    const msgs = await publish(client, eventFrom(who));
    expect(
      msgs.at(-1)[3] === "blocked: authed=none",
      `plugin should get no key before AUTH: ${JSON.stringify(msgs)}`,
    );
    expect(!msgs.some((m) => m[0] === "AUTH"), "a write does not start the AUTH flow");
  }
  pass("testNothingBeforeAuth");
}

async function testAuthedKeyForEveryEvent({ client }) {
  client.send(["REQ", "get-challenge", { kinds: [4] }]);
  const challenge = await client.waitFor((m) => m[0] === "AUTH", 5_000);
  await client.waitFor((m) => m[0] === "CLOSED", 5_000);
  client.send(["AUTH", signEvent(challenge[1], "wss://relay.test", ids[0].sec)]);
  await client.waitFor((m) => m[3] === "successfully authenticated", 10_000);

  // signed by the authenticated key, and by another key
  for (const who of [0, 1]) {
    const msgs = await publish(client, eventFrom(who));
    expect(
      msgs.at(-1)[3] === `blocked: authed=${ids[0].pub}`,
      `plugin should get the authenticated key for an event from ${who}: ${JSON.stringify(msgs)}`,
    );
  }

  // NIP-70 protected events behave as before
  const own = await publish(client, eventFrom(0, [["-"]]));
  expect(own.at(-1)[3] === `blocked: authed=${ids[0].pub}`, `protected event by the authenticated key: ${JSON.stringify(own)}`);
  const other = await publish(client, eventFrom(1, [["-"]]));
  expect(/^restricted: must be published by the author/.test(other.at(-1)[3]), `protected event by another key: ${JSON.stringify(other)}`);
  pass("testAuthedKeyForEveryEvent");
}

async function main() {
  console.log("* write policy plugin authed key tests");
  writeConfig(relayConfig(), relayCfgPath);

  await runRelaySuite({
    relayConfigPath: relayCfgPath,
    relayPort,
    relayDbPath: relayDbDir,
    tests: async ({ client }) => {
      await testNothingBeforeAuth({ client });
      await testAuthedKeyForEveryEvent({ client });
    },
  });
  console.log("All plugin authed key tests passed!");
}

main().catch((err) => {
  console.error(err && err.stack ? err.stack : String(err));
  process.exit(1);
});
