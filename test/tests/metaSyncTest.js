// LMDB meta pages are synced at commit (hoytech/strfry#282): `strfry info`
// reports the environment flag, and writing one event per commit still works.
import os from "node:os";
import path from "node:path";
import { writeConfig, cleanDb, config, runStrfry } from "../utils/relay.js";
import { finalizeEvent } from "@nostr/tools";
import { hexToBytes } from "../utils/events.js";
import ids from "../utils/dummyIds.json" with { type: "json" };

const workDir = path.join(os.tmpdir(), "strfry-tests");
const dbDir = path.join(workDir, "meta-sync-db");
const cfgPath = path.join(workDir, "meta-sync.conf");

function expect(cond, msg) {
  if (!cond) throw new Error(msg);
}

function strfry(args, input) {
  const res = runStrfry(["--config", cfgPath, ...args], input === undefined ? {} : { input });
  expect(res.status === 0, `strfry ${args.join(" ")} exited ${res.status}: ${res.stderr}`);
  return res.stdout;
}

function main() {
  console.log("* LMDB meta page sync tests");
  cleanDb(dbDir);
  writeConfig(config(dbDir), cfgPath);

  // a new DB, then the same DB opened again
  for (const when of ["new DB", "existing DB"]) {
    const out = strfry(["info"]);
    expect(/^LMDB meta page sync: yes$/m.test(out), `${when}: info reports meta page sync: ${out}`);
  }
  console.log("Pass: info reports meta page sync");

  const now = Math.floor(Date.now() / 1000);
  const evs = Array.from({ length: 20 }, (_, i) =>
    finalizeEvent({ kind: 1, tags: [], content: `meta sync ${i}`, created_at: now - i }, hexToBytes(ids[0].sec)),
  );
  strfry(["import", "--write-batch=1"], evs.map((e) => JSON.stringify(e)).join("\n") + "\n");
  const exported = strfry(["export"]).trim().split("\n").filter(Boolean).map((l) => JSON.parse(l).id);
  expect(exported.length === evs.length && evs.every((e) => exported.includes(e.id)), `all events written: ${exported.length}`);
  console.log("Pass: one event per commit");

  console.log("All LMDB meta page sync tests passed!");
}

try {
  main();
} catch (err) {
  console.error(err && err.stack ? err.stack : String(err));
  process.exit(1);
}
