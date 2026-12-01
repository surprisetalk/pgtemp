// pgtemp's live checks. They need the network, so pc's pgtemp-probe.timer (/etc/nixos/flake.nix) runs this each hour.
// It stores each check's result in PROBE, and status.ts reads them. Run: deno task probe
// NOTE: A failed check stores its error as its detail and does not crash the probe. Alternative: crash and store nothing.
// status.ts then shows only a stale result, and the error stays in pc's journal, out of snitch's report.

export type Check = { ok: boolean; detail: string };
export type Probe = { at: string; checks: Record<string, Check> };

const home = Deno.env.get("HOME") ??
  (() => {
    throw new Error(
      "pgtemp: expected HOME in the environment, received none. Fix: run as a user with a home directory.",
    );
  })();
export const PROBE = `${home}/.local/state/pgtemp-probe.json`;

const get = async (url: string, fix: string) => {
  const res = await fetch(url, { headers: { "user-agent": "pgtemp-probe" }, signal: AbortSignal.timeout(10_000) })
    .catch((e) => {
      throw new Error(`no answer from ${url}. Expected: an answer within 10s. Received: ${e}. ${fix}`);
    });
  const text = await res.text();
  if (!res.ok) throw new Error(`${url} answered HTTP ${res.status}. Received: ${text.slice(0, 200)}. ${fix}`);
  return JSON.parse(text);
};

const shape = (url: string, expected: string, received: unknown): never => {
  throw new Error(`${url} changed shape. Expected: ${expected}. Received: ${JSON.stringify(received)?.slice(0, 200)}`);
};

const settle = (f: () => Promise<Check>): Promise<Check> =>
  f().catch((e) => ({ ok: false, detail: e instanceof Error ? e.message : String(e) }));

if (import.meta.main) {
  const { version } = JSON.parse(await Deno.readTextFile(new URL("deno.json", import.meta.url)));
  const JSR = "https://jsr.io/@surprisetalk/pgtemp/meta.json";
  const CI =
    "https://api.github.com/repos/surprisetalk/pgtemp/actions/workflows/ci.yml/runs?branch=main&status=completed&per_page=1";
  const [jsr, ci, audit] = await Promise.all([
    settle(async () => {
      const meta = await get(JSR, "Likely fix: check https://jsr.io/@surprisetalk/pgtemp.");
      const latest = typeof meta?.latest === "string" ? meta.latest : shape(JSR, `{ "latest": "<version>" }`, meta);
      return { ok: latest === version, detail: `deno.json ${version}, JSR ${latest}` };
    }),
    settle(async () => {
      const runs = await get(
        CI,
        "Likely fix: GitHub rate-limits 60 requests an hour per IP. Wait, or check githubstatus.com.",
      );
      const run = runs?.workflow_runs?.[0];
      const conclusion = typeof run?.conclusion === "string"
        ? run.conclusion
        : shape(CI, `{ "workflow_runs": [{ "conclusion": "success" }] }`, runs);
      return { ok: conclusion === "success", detail: `CI ${conclusion}: ${run.html_url}` };
    }),
    settle(async () => {
      // deno audit exits nonzero for an advisory and for a network error alike. Its output tells them apart.
      const { code, stdout, stderr } = await new Deno.Command(Deno.execPath(), {
        args: ["audit"],
        cwd: new URL(".", import.meta.url),
        stdin: "null",
        signal: AbortSignal.timeout(30_000),
      }).output();
      const out = new TextDecoder().decode(new Uint8Array([...stdout, ...stderr])).trim();
      return { ok: code === 0, detail: `deno audit exits ${code}: ${out.slice(0, 500)}` };
    }),
  ]);
  const probe: Probe = {
    at: new Date().toISOString(),
    checks: {
      "JSR serves the version in deno.json.": jsr,
      "CI passed on the latest finished run on main.": ci,
      "deno audit finds no known vulnerabilities in deno.lock.": audit,
    },
  };
  // A crash mid-write must not leave half a file: write a temp file, then rename it over PROBE.
  await Deno.mkdir(`${home}/.local/state`, { recursive: true });
  const tmp = `${PROBE}.${crypto.randomUUID()}`;
  await Deno.writeTextFile(tmp, JSON.stringify(probe, null, 1));
  await Deno.rename(tmp, PROBE);
  console.log(JSON.stringify(probe, null, 1));
}
