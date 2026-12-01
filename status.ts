#!/usr/bin/env -S deno run --no-config --allow-read --allow-env=HOME
// pgtemp's status for snitch (~/Developer/snitch/projects.tsv). Prints one JSON object of conditions and exits 1 when
// any scores below 1.0. Run: ./status.ts
// It only reads what probe.ts stored, so it makes no network call and answers in well under 1 s.
// NOTE: snitch runs ./status.ts, not `deno task status`. deno task first caches every npm package in deno.lock, so
// after a lock change it downloads pglite. --no-config keeps deno run from doing the same. Alternative: `deno task
// status`, the usual command. It then needs the network once per dependency bump.
import { type Check, PROBE, type Probe } from "./probe.ts";

// NOTE: Only pc prints conditions, because only pc runs the probe. The Mac prints one line and exits 0. Alternative: a
// probe on each host. Its checks give the same answer on both hosts, so it doubles the job and its install for no signal.
if (Deno.build.os !== "linux") {
  console.log("pgtemp: the live checks run on pc (probe.ts, pgtemp-probe.timer), so this host has none.");
  Deno.exit(0);
}

// Twice the timer's hourly interval, so that one missed run does not fail the check.
const MAX_AGE_S = 2 * 3600;
const FRESH = "pgtemp-probe.timer stored its checks in the past 2 h.";
const FIX = "Likely fix: on pc, run `systemctl status pgtemp-probe` and `journalctl -u pgtemp-probe`.";

const bad = (expected: string, received: unknown): never => {
  throw new Error(
    `status: ${PROBE} has the wrong shape.\n\n  Expected: ${expected}\n  Received: ${
      JSON.stringify(received)?.slice(0, 200)
    }\n\n  Likely fix: run \`deno task probe\` to rewrite it.`,
  );
};
const decode = (o: unknown): Probe => {
  const record = (x: unknown): x is Record<string, unknown> => typeof x === "object" && x !== null && !Array.isArray(x);
  if (!record(o) || typeof o.at !== "string" || Number.isNaN(Date.parse(o.at)) || !record(o.checks))
    return bad(`{ "at": "<ISO time>", "checks": { ... } }`, o);
  const checks: Record<string, Check> = {};
  for (const [name, c] of Object.entries(o.checks)) {
    if (!record(c) || typeof c.ok !== "boolean" || typeof c.detail !== "string")
      return bad(`"${name}": { "ok": <boolean>, "detail": "<text>" }`, c);
    checks[name] = { ok: c.ok, detail: c.detail };
  }
  return { at: o.at, checks };
};

const probe = await Deno.readTextFile(PROBE).then((t) => decode(JSON.parse(t)), (e) => {
  if (!(e instanceof Deno.errors.NotFound)) throw e;
  return null;
});
const age = probe ? (Date.now() - Date.parse(probe.at)) / 1000 : Infinity;
const fresh = age <= MAX_AGE_S;
console.log(
  probe
    ? `probe ran ${(age / 60).toFixed(0)} min ago (${probe.at})`
    : `status: no probe result.\n\n  Expected: ${PROBE}\n  Received: no file\n\n  ${FIX}`,
);
if (probe && !fresh) console.log(`status: the probe result is stale. Expected: 0 to 2 h old. ${FIX}`);
for (const [name, c] of Object.entries(probe?.checks ?? {}))
  console.log(`${c.ok ? "ok  " : "FAIL"} ${name} ${c.detail}`);
const conditions: Record<string, { "0": number }> = {
  [FRESH]: { "0": Math.floor(MAX_AGE_S / Math.max(age, 1) * 100) / 100 },
  // A stale result says nothing about now, so each check scores 0 until the probe runs again.
  ...Object.fromEntries(Object.entries(probe?.checks ?? {}).map(([name, c]) => [name, { "0": fresh && c.ok ? 1 : 0 }])),
};
console.log(JSON.stringify(conditions, null, 1));
if (Object.values(conditions).some((c) => c["0"] < 1)) Deno.exit(1);
