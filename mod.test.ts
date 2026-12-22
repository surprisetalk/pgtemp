import { assertEquals, assertNotEquals, assertRejects, assertStringIncludes } from "@std/assert";
import type { Extension, Extensions } from "@electric-sql/pglite";
import { amcheck } from "@electric-sql/pglite/contrib/amcheck";
import { bloom } from "@electric-sql/pglite/contrib/bloom";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { btree_gist } from "@electric-sql/pglite/contrib/btree_gist";
import { citext } from "@electric-sql/pglite/contrib/citext";
import { cube } from "@electric-sql/pglite/contrib/cube";
import { dict_int } from "@electric-sql/pglite/contrib/dict_int";
import { dict_xsyn } from "@electric-sql/pglite/contrib/dict_xsyn";
import { earthdistance } from "@electric-sql/pglite/contrib/earthdistance";
import { file_fdw } from "@electric-sql/pglite/contrib/file_fdw";
import { fuzzystrmatch } from "@electric-sql/pglite/contrib/fuzzystrmatch";
import { hstore } from "@electric-sql/pglite/contrib/hstore";
import { intarray } from "@electric-sql/pglite/contrib/intarray";
import { isn } from "@electric-sql/pglite/contrib/isn";
import { lo } from "@electric-sql/pglite/contrib/lo";
import { ltree } from "@electric-sql/pglite/contrib/ltree";
import { pageinspect } from "@electric-sql/pglite/contrib/pageinspect";
import { pg_buffercache } from "@electric-sql/pglite/contrib/pg_buffercache";
import { pg_freespacemap } from "@electric-sql/pglite/contrib/pg_freespacemap";
import { pg_surgery } from "@electric-sql/pglite/contrib/pg_surgery";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { pg_visibility } from "@electric-sql/pglite/contrib/pg_visibility";
import { pg_walinspect } from "@electric-sql/pglite/contrib/pg_walinspect";
import { pgcrypto } from "@electric-sql/pglite/contrib/pgcrypto";
import { seg } from "@electric-sql/pglite/contrib/seg";
import { tablefunc } from "@electric-sql/pglite/contrib/tablefunc";
import { tcn } from "@electric-sql/pglite/contrib/tcn";
import { tsm_system_rows } from "@electric-sql/pglite/contrib/tsm_system_rows";
import { tsm_system_time } from "@electric-sql/pglite/contrib/tsm_system_time";
import { unaccent } from "@electric-sql/pglite/contrib/unaccent";
import { uuid_ossp } from "@electric-sql/pglite/contrib/uuid_ossp";
import postgres from "postgres";
import { connect } from "node:net";
import type { Socket } from "node:net";
import type { Buffer } from "node:buffer";
import { pgtemp, type Sql } from "./mod.ts";

// Every test boots from this one, because a boot from a snapshot skips initdb. The
// recipe is the one in the cold-boot warning and the readme, word for word, so that
// a run here proves it.
const MIGRATIONS = "";
const key = new TextEncoder().encode(MIGRATIONS + await Deno.readTextFile("deno.lock"));
const path = `/tmp/pgtemp/${new Uint8Array(await crypto.subtle.digest("SHA-256", key)).toHex()}.tar`;
const base = await Deno.readFile(path).then((b) => new Blob([b]), async (e) => {
  if (!(e instanceof Deno.errors.NotFound)) throw e;
  await using pg = await pgtemp({ setup: MIGRATIONS });
  const snap = await pg.snapshot();
  await Deno.mkdir("/tmp/pgtemp", { recursive: true });
  const tmp = `${path}.${crypto.randomUUID()}`; // rename: parallel files never read half a file
  await Deno.writeFile(tmp, snap.stream());
  await Deno.rename(tmp, path);
  return snap;
});

// This test must stay first in the file: the warning fires once per process, at the
// second boot without a snapshot. `base` is the first only when /tmp/pgtemp misses, so
// three cold boots give exactly one warning either way.
Deno.test("a second cold boot warns once, with the snapshot fix", async () => {
  const warn = console.warn;
  const warned: string[] = [];
  console.warn = (msg: string) => warned.push(msg);
  try {
    await using pg = await pgtemp({ snapshot: base });
    await pg.reset();
    assertEquals(warned, []);
    for (let i = 0; i < 3; i++) await (await pgtemp()).close();
    assertEquals(warned.length, 1);
    assertStringIncludes(warned[0], "pgtemp({ snapshot })");
  } finally {
    console.warn = warn;
  }
});

Deno.test("boots and resets run with 16MB of shared_buffers", async () => {
  await using pg = await pgtemp({ snapshot: base });
  assertEquals((await pg.sql`show shared_buffers`)[0].shared_buffers, "16MB");
  await pg.reset();
  assertEquals((await pg.sql`show shared_buffers`)[0].shared_buffers, "16MB");
});

Deno.test("happy path: connect and select 1", async () => {
  await using pg = await pgtemp({ snapshot: base });
  const [row] = await pg.sql`select 1 as n`;
  assertEquals(row.n, 1);
});

// pg-gateway writes each reply message on its own. With Nagle on, every write after
// the first waits for the client's delayed ACK, 40ms on Linux, so a query that takes a
// millisecond took ~85ms.
Deno.test("a query round trip does not wait on a delayed ACK", async () => {
  await using pg = await pgtemp({ snapshot: base });
  await pg.sql`select 1`;
  const n = 50;
  const t = performance.now();
  for (let i = 0; i < n; i++) await pg.sql`select ${i}::int as i`;
  const ms = performance.now() - t;
  if (ms > 1000) {
    throw new Error(
      `${n} sequential queries took ${ms.toFixed(0)}ms. expected under 1000ms; ` +
        `at 40ms or more a query, a socket writes with Nagle on. likely fix: noDelay on the listener.`,
    );
  }
});

Deno.test("setup SQL runs before first query", async () => {
  await using pg = await pgtemp({ snapshot: base, setup: `create table t (id int); insert into t values (42);` });
  const [row] = await pg.sql`select id from t`;
  assertEquals(row.id, 42);
});

Deno.test("setup accepts an array of statements", async () => {
  await using pg = await pgtemp({ snapshot: base, setup: [`create table a (x int)`, `insert into a values (1), (2)`] });
  const [row] = await pg.sql`select count(*)::int as c from a`;
  assertEquals(row.c, 2);
});

Deno.test("concurrent instances: distinct ports, isolated data", async () => {
  await using a = await pgtemp({ snapshot: base, setup: `create table m (v text); insert into m values ('a')` });
  await using b = await pgtemp({ snapshot: base, setup: `create table m (v text); insert into m values ('b')` });
  assertNotEquals(a.port, b.port);
  const [ra] = await a.sql`select v from m`;
  const [rb] = await b.sql`select v from m`;
  assertEquals([ra.v, rb.v], ["a", "b"]);
});

Deno.test("extensions load (citext)", async () => {
  await using pg = await pgtemp({
    snapshot: base,
    extensions: { citext },
    setup: `create extension if not exists citext; create table u (name citext); insert into u values ('Foo')`,
  });
  const [row] = await pg
    .sql`select count(*)::int as c from u where name = 'foo'`;
  assertEquals(row.c, 1);
});

// Deno's default resource/op sanitizer fails the test if close() leaks the
// listener, backend, or driver connections — so a passing test IS the leak-free
// guarantee. (Immediate port re-bind is unreliable: a client socket lingers in
// TIME_WAIT, which is OS behavior, not a leak.) close() must also be idempotent.
Deno.test("teardown is clean and idempotent", async () => {
  const pg = await pgtemp({ snapshot: base });
  await pg.close();
  await pg.close();
});

Deno.test(
  "adversarial: bad setup SQL surfaces an error, not a hang",
  async () => {
    await assertRejects(() => pgtemp({ snapshot: base, setup: `this is not valid sql` }));
  },
);

Deno.test("adversarial: querying after close fails loudly", async () => {
  const pg = await pgtemp({ snapshot: base });
  await pg.close();
  await assertRejects(() => pg.sql`select 1`);
});

Deno.test(
  "adversarial: overlapping queries on one connection don't corrupt",
  async () => {
    await using pg = await pgtemp({ snapshot: base, setup: `create table nums (n int)` });
    await Promise.all(
      Array.from(
        { length: 25 },
        (_, i) => pg.sql`insert into nums values (${i})`,
      ),
    );
    const [row] = await pg
      .sql`select count(*)::int as c, sum(n)::int as s from nums`;
    assertEquals([row.c, row.s], [25, 300]);
  },
);

Deno.test("snapshot round-trips data and DDL", async () => {
  await using pg = await pgtemp({ snapshot: base, setup: `create table t (n int)` });
  await pg.sql`insert into t values (1)`;
  const snap = await pg.snapshot();

  await pg.sql`insert into t values (2)`;
  await pg.sql`create table extra (x int)`;
  await pg.reset(snap);

  const [row] = await pg.sql`select count(*)::int as c, sum(n)::int as s from t`;
  assertEquals([row.c, row.s], [1, 1]);
  await assertRejects(() => pg.sql`select x from extra`); // DDL rolled back too
});

Deno.test("reset() with no snapshot rebuilds setup", async () => {
  await using pg = await pgtemp({ snapshot: base, setup: [`create table t (n int)`, `insert into t values (7)`] });
  await pg.sql`drop table t`;
  await pg.reset();
  const [row] = await pg.sql`select n from t`;
  assertEquals(row.n, 7);
});

Deno.test("reset keeps the listener: url and port survive", async () => {
  await using pg = await pgtemp({ snapshot: base });
  const { url, port } = pg;
  await pg.reset();
  assertEquals([pg.url, pg.port], [url, port]);
  const [row] = await pg.sql`select 1 as n`;
  assertEquals(row.n, 1);
});

Deno.test("pgtemp({ snapshot }) boots restored, and stays isolated", async () => {
  await using seed = await pgtemp({
    snapshot: base,
    setup: `create table t (v text); insert into t values ('seeded')`,
  });
  const snapshot = await seed.snapshot();

  await using a = await pgtemp({ snapshot });
  await using b = await pgtemp({ snapshot });
  await a.sql`update t set v = 'a'`;
  const [ra] = await a.sql`select v from t`;
  const [rb] = await b.sql`select v from t`;
  assertEquals([ra.v, rb.v], ["a", "seeded"]);
});

Deno.test("snapshot composes with setup: shared base, per-instance extras", async () => {
  await using seed = await pgtemp({ snapshot: base, setup: `create table base (n int)` });
  const snapshot = await seed.snapshot();

  await using pg = await pgtemp({
    snapshot,
    setup: `create table extra (n int); insert into base values (1)`,
  });
  const [row] = await pg
    .sql`select (select count(*)::int from base) as b, (select count(*)::int from extra) as e`;
  assertEquals([row.b, row.e], [1, 0]);
});

Deno.test("snapshot round-trips an extension", async () => {
  await using seed = await pgtemp({
    snapshot: base,
    extensions: { citext },
    setup: `create extension citext; create table u (name citext); insert into u values ('Foo')`,
  });
  const snapshot = await seed.snapshot();

  await using pg = await pgtemp({ extensions: { citext }, snapshot });
  const [row] = await pg
    .sql`select count(*)::int as c from u where name = 'foo'`;
  assertEquals(row.c, 1);
});

Deno.test("adversarial: snapshot() and reset() after close fail loudly", async () => {
  const pg = await pgtemp({ snapshot: base });
  await pg.close();
  await assertRejects(() => pg.snapshot(), Error, "after close()");
  await assertRejects(() => pg.reset(), Error, "after close()");
});

// PGlite hands an unrecognized data dir to Emscripten, which silently boots an
// *empty* database — the worst possible outcome for a test fixture. pgtemp must
// reject the blob before it gets there.
Deno.test("adversarial: a garbage snapshot is rejected, not booted empty", async () => {
  const e = await assertRejects(() => pgtemp({ snapshot: new Blob([new Uint8Array([1, 2, 3, 4])]) }));
  assertStringIncludes((e as Error).message, "not a snapshot");
});

// A snapshot cached on disk outlives a pgtemp upgrade, and a new PGlite can run a
// new Postgres major. PGlite then throws only "failed to initialize properly".
Deno.test("adversarial: a snapshot from another Postgres major names the fix", async () => {
  const tar = new Uint8Array(await base.arrayBuffer());
  const name = new TextEncoder().encode("/PG_VERSION\0");
  let at = -1;
  for (let i = 0; i < tar.length && at < 0; i += 512) if (name.every((b, j) => tar[i + j] === b)) at = i;
  tar.set(new TextEncoder().encode("17"), at + 512); // the file's body follows its 512-byte header
  const e = await assertRejects(() => pgtemp({ snapshot: new Blob([tar]) }));
  assertStringIncludes((e as Error).message, "could not boot this snapshot");
  assertStringIncludes((e as Error).message, "deno.lock in its cache key");
});

// A gzip header is trivially forgeable and PGlite boots the result as an empty
// database, so the gzip must be decompressed far enough to see the tar header.
Deno.test("adversarial: a valid gzip of non-tar bytes is rejected", async () => {
  const gz = new Blob([
    await new Response(
      new Blob(["not a tar at all"]).stream().pipeThrough(
        new CompressionStream("gzip"),
      ),
    ).arrayBuffer(),
  ]);
  const e = await assertRejects(() => pgtemp({ snapshot: gz }));
  assertStringIncludes((e as Error).message, "not a snapshot");
});

Deno.test("a gzip-compressed snapshot is still accepted", async () => {
  await using seed = await pgtemp({ snapshot: base, setup: `create table t (v text); insert into t values ('gz')` });
  const snapshot = new Blob([
    await new Response(
      (await seed.snapshot()).stream().pipeThrough(
        new CompressionStream("gzip"),
      ),
    ).arrayBuffer(),
  ]);

  await using pg = await pgtemp({ snapshot });
  const [row] = await pg.sql`select v from t`;
  assertEquals(row.v, "gz");
});

Deno.test("adversarial: a rejected reset leaves the instance usable", async () => {
  await using pg = await pgtemp({ snapshot: base, setup: `create table t (n int); insert into t values (5)` });
  await assertRejects(() => pg.reset(new Blob(["nonsense"])));
  const [row] = await pg.sql`select n from t`;
  assertEquals(row.n, 5);
});

// The socket outlives the backend swap, so the connection has to keep working
// across it. The transaction matters: outside one, postgres.js papers over a
// broken session by reconnecting, and the assertion would hold either way.
Deno.test("a connection opened against url survives a reset", async () => {
  await using pg = await pgtemp({ snapshot: base, setup: `create table t (v text)` });
  const own = postgres(pg.url, { max: 1, prepare: false, onnotice: () => {} });
  const insert = (sql: Sql | postgres.TransactionSql, v: string) => sql`insert into t (v) values (${v})`;
  try {
    await insert(own, "a");
    await pg.reset();
    await own.begin((tx) => insert(tx, "b"));
    const [row] = await own`select count(*)::int as n from t`;
    assertEquals(row.n, 1); // reset rebuilt from setup, so only 'b' survives
  } finally {
    await own.end();
  }
});

// Closing the sockets on every swap instead of letting them ride looked like a fix
// and was not: the driver only hears about a dead socket from an event, so a query
// issued first lands on it as `read ECONNRESET` / `write CONNECTION_CLOSED`. One
// reset rarely catches it — a suite's worth does. 20 cycles keep the suite under 10s.
// Alternative: 60 cycles. They catch a rarer race but cost ~3s more on each run.
Deno.test("adversarial: many resets under a long-lived pool", async () => {
  await using pg = await pgtemp({ snapshot: base, setup: `create table t (v text)` });
  const own = postgres(pg.url, { max: 1, prepare: false, onnotice: () => {} });
  try {
    for (let i = 0; i < 20; i++) {
      await pg.reset();
      await own`insert into t (v) values (${"a" + i})`;
      await own.begin(async (tx) => {
        await tx`insert into t (v) values (${"b" + i})`;
        await tx`select v from t where v = ${"a" + i}`;
      });
      const [row] = await own`select count(*)::int as n from t`;
      assertEquals(row.n, 2, `cycle ${i} should see only its own two rows`);
    }
  } finally {
    await own.end();
  }
});

// postgres.js drops the promise for its own fetch_types query, so the refusal below
// also lands as a dangling rejection — with the same message, which is the point.
// Deno fails the whole file on one of those, so it is swallowed here by message.
globalThis.addEventListener("unhandledrejection", (e) => {
  if (String((e.reason as Error)?.message).includes("prepared statements are not supported")) e.preventDefault();
});

// `prepare: false` is the contract, so the wire enforces it rather than trusting
// it: a name outlives the backend that parsed it, and reset() would leave the
// driver binding into a session that never saw the Parse. Failing at the Parse
// puts the fix where the mistake is, not three resets downstream. A stock
// postgres.js client — prepare on, as most people have it — must reject, not hang.
Deno.test("adversarial: a named prepared statement is refused, with the fix in the error", async () => {
  await using pg = await pgtemp({ snapshot: base, setup: `create table t (v text)` });
  const own = postgres(pg.url, { max: 1, onnotice: () => {} }); // prepare defaults on
  try {
    const e = await assertRejects(() => own`insert into t (v) values (${"a"})`) as postgres.PostgresError;
    assertStringIncludes(e.message, "prepared statements are not supported");
    assertStringIncludes(e.message, "prepare: false");
  } finally {
    await own.end();
  }
  // one bad client does not take the instance with it
  const [row] = await pg.sql`select count(*)::int as n from t`;
  assertEquals(row.n, 0);
});

// The check reads the Parse *name*, not the SQL, so server-side PREPARE is not
// its business — it is ordinary SQL in an unnamed statement. It is session state
// like any other, so a reset takes it.
Deno.test("server-side PREPARE is untouched, and does not survive a reset", async () => {
  await using pg = await pgtemp({ snapshot: base, setup: `create table t (v text)` });
  await pg.sql`prepare ins (text) as insert into t (v) values ($1)`.simple();
  await pg.sql`execute ins ('a')`.simple();
  assertEquals((await pg.sql`select v from t`)[0].v, "a");
  await pg.reset();
  const e = await assertRejects(() => pg.sql`execute ins ('b')`.simple()) as postgres.PostgresError;
  assertEquals(e.code, "26000");
});

// The unnamed statement is how `prepare: false` talks, and it must stay allowed:
// same Parse message code, empty name.
Deno.test("the bundled client never names a statement, across a reset", async () => {
  await using pg = await pgtemp({ snapshot: base, setup: `create table t (a int, b text)` });
  await pg.sql`insert into t (a, b) values (${1}, ${"x"})`;
  await pg.reset();
  await pg.sql.begin(async (tx) => {
    await tx`insert into t (a, b) values (${2}, ${"x"})`;
    assertEquals((await tx`select a from t where a = ${2}`).length, 1);
    await tx`update t set b = ${"z"} where a = ${2}`;
  });
  const [row] = await pg.sql`select b from t where a = ${2}`;
  assertEquals(row.b, "z");
  const [count] = await pg.sql`select count(*)::int as n from t`;
  assertEquals(count.n, 1); // the reset cleared the pre-reset row
});

// One backend, many clients. The bytes a connection is promised must reach it
// unchanged, and a transaction must not be cut in half by another connection's
// statements. Everything below is about those two properties.

Deno.test("a pooled driver runs concurrent queries across connections", async () => {
  await using pg = await pgtemp({ snapshot: base, setup: `create table t (id serial primary key, v int)` });
  const own = postgres(pg.url, { max: 8, prepare: false, onnotice: () => {} });
  try {
    const rows = await Promise.all(
      Array.from({ length: 40 }, (_, i) => own`insert into t (v) values (${i}) returning id`),
    );
    assertEquals(rows.length, 40);
    const [row] = await own`select count(*)::int as c, sum(v)::int as s from t`;
    assertEquals([row.c, row.s], [40, 780]);
    // every insert got a distinct id — none was answered with another's bytes
    assertEquals(new Set(rows.map((r) => r[0].id)).size, 40);
  } finally {
    await own.end();
  }
});

// The one that fails loudly if the backend changes hands mid-transaction: a
// rollback would take the interleaved connection's rows down with it, and a
// commit would keep rows that were supposed to vanish.
Deno.test("adversarial: concurrent transactions do not interleave", async () => {
  await using pg = await pgtemp({ snapshot: base, setup: `create table t (v text)` });
  const own = postgres(pg.url, { max: 6, prepare: false, onnotice: () => {} });
  try {
    const results = await Promise.allSettled(
      Array.from({ length: 12 }, (_, i) =>
        own.begin(async (tx) => {
          await tx`insert into t (v) values (${"row" + i})`;
          await tx`select pg_sleep(0.005)`; // widen the window a real interleave would use
          await tx`insert into t (v) values (${"row" + i + "b"})`;
          if (i % 2 === 1) throw new Error("rollback " + i);
        })),
    );
    assertEquals(results.filter((r) => r.status === "fulfilled").length, 6);
    const kept = (await own`select v from t order by v`).map((r) => r.v);
    assertEquals(kept.length, 12); // 6 committed transactions, 2 rows each
    for (let i = 0; i < 12; i += 2) {
      assertEquals(kept.includes("row" + i), true, `row${i} committed but is missing`);
      assertEquals(kept.includes("row" + (i + 1)), false, `row${i + 1} rolled back but survived`);
    }
  } finally {
    await own.end();
  }
});

// A raw socket, because postgres.js is too well behaved to reproduce this: the
// client has to disappear with a transaction still open. PGlite's session does
// not die with the socket, so without cleanup the next connection inherits it.
const startup = () => {
  const params = new TextEncoder().encode("user\0postgres\0database\0postgres\0\0");
  const out = new Uint8Array(8 + params.length);
  const view = new DataView(out.buffer);
  view.setUint32(0, out.length);
  view.setUint32(4, 196608); // protocol 3.0
  out.set(params, 8);
  return out;
};

const query = (sql: string) => {
  const body = new TextEncoder().encode(sql + "\0");
  const out = new Uint8Array(5 + body.length);
  out[0] = 0x51; // 'Q'
  new DataView(out.buffer).setUint32(1, 4 + body.length);
  out.set(body, 5);
  return out;
};

// Resolves on the next ReadyForQuery, whose status byte says whether the backend
// is idle ('I'), in a transaction ('T'), or in a failed one ('E').
const untilReady = (socket: Socket) =>
  new Promise<string>((resolve, reject) => {
    const onData = (chunk: Buffer) => {
      for (let i = 0; i + 5 < chunk.length; i += 1 + chunk.readUInt32BE(i + 1)) {
        if (chunk[i] === 0x5a) {
          socket.off("data", onData);
          return resolve(String.fromCharCode(chunk[i + 5]));
        }
      }
    };
    socket.on("data", onData);
    socket.once("error", reject);
  });

const open = async (port: number) => {
  const socket = connect({ port, host: "127.0.0.1", allowHalfOpen: true });
  socket.on("error", () => {}); // a destroyed peer can surface as ECONNRESET
  socket.write(startup());
  assertEquals(await untilReady(socket), "I");
  return socket;
};

// Parse and Flush, with no Sync.
const parse = (name: string, sql: string) => {
  const body = new TextEncoder().encode(`${name}\0${sql}\0\0\0`);
  return new Uint8Array([0x50, 0, 0, 0, 4 + body.length, ...body, 0x48, 0, 0, 0, 4]);
};

const tick = () => new Promise((resolve) => setTimeout(resolve, 20)); // lets the server read what was written

// Opens a transaction on `holder`, then queues a second one behind it.
const block = async (holder: Socket, queued: Socket) => {
  holder.write(query("begin; insert into t (v) values ('ghost')"));
  assertEquals(await untilReady(holder), "T");
  queued.write(query("begin; insert into t (v) values ('queued ghost')"));
  await tick();
};

// The instance must still answer, not deadlock behind a lease nobody will release, and
// must not inherit the abandoned transaction.
for (
  const [how, leave] of [
    ["dies", (socket: Socket) => socket.destroy()],
    ["sends Terminate, and keeps its half open,", (socket: Socket) => socket.write(new Uint8Array([0x58, 0, 0, 0, 4]))],
    ["names a statement, and keeps its half open,", (socket: Socket) => socket.write(parse("s", "select 1"))],
    // Postgres ignores every message after the failed Parse, up to a Sync.
    ["fails a statement and dies", async (socket: Socket) => {
      socket.write(parse("", "nope"));
      await tick();
      socket.destroy();
    }],
  ] as const
) {
  Deno.test(`adversarial: a client that ${how} mid-transaction does not strand the backend`, async () => {
    await using pg = await pgtemp({ snapshot: base, setup: `create table t (v text)` });
    const [holder, queued] = [await open(pg.port), await open(pg.port)];
    await block(holder, queued);
    await leave(queued);
    await tick(); // the queued client goes first
    await leave(holder);

    await pg.sql`insert into t (v) values ('after')`;
    assertEquals([...await pg.sql`select v from t`], [{ v: "after" }]);
    holder.destroy();
    queued.destroy();
  });
}

Deno.test("adversarial: reset and close do not wait on another connection's open transaction", async () => {
  await using pg = await pgtemp({ snapshot: base, setup: `create table t (v text)` });
  const clients = [await open(pg.port), await open(pg.port)] as const;
  await block(...clients);
  const old = pg.sql`insert into t (v) values ('old')`.execute();
  await pg.reset();
  await old; // it ran on the old backend, so the new one does not have its row
  const [holder] = clients;
  holder.write(query("insert into t (v) values ('leak')"));
  assertEquals(await untilReady(holder), "E"); // the transaction is lost, the connection is not
  holder.write(query("rollback"));
  assertEquals(await untilReady(holder), "I");
  assertEquals([...await pg.sql`select v from t`], []);
  for (const client of clients) client.destroy();

  const others = [await open(pg.port), await open(pg.port)] as const;
  await block(...others);
  others[0].write(parse("", "select 1")); // mid-statement, still inside its transaction
  await tick();
  const last = pg.sql`insert into t (v) values ('last')`.execute();
  await pg.close();
  await last;
  for (const other of others) other.destroy();
});

Deno.test("adversarial: a statement with no Sync dies with its client", async () => {
  await using pg = await pgtemp({ snapshot: base, setup: `create table t (v text)` });
  const socket = await open(pg.port);
  socket.write(parse("", "insert into t values ('unsynced')"));
  socket.write(new Uint8Array([0x42, 0, 0, 0, 12, 0, 0, 0, 0, 0, 0, 0, 0])); // Bind
  socket.write(new Uint8Array([0x45, 0, 0, 0, 9, 0, 0, 0, 0, 0, 0x48, 0, 0, 0, 4])); // Execute, Flush
  await tick();
  socket.destroy();
  assertEquals([...await pg.sql`select v from t`], []);
});

// A disconnect here makes postgres.js write to a null socket, which crashes the process.
Deno.test("a pool's transaction fails across a reset, and the pool stays usable", async () => {
  await using pg = await pgtemp({ snapshot: base, setup: `create table t (v text)` });
  const own = postgres(pg.url, { max: 1, prepare: false, onnotice: () => {} });
  try {
    await assertRejects(
      () =>
        own.begin(async (tx) => {
          await tx`insert into t (v) values (${"old"})`;
          await pg.reset();
          await tx`insert into t (v) values (${"leak"})`;
        }),
      Error,
      "current transaction is aborted",
    );
    assertEquals([...await own`select v from t`], []);
  } finally {
    await own.end();
  }
});

// The reset lands at any point of a statement, so between a Parse and its Sync too. One
// cycle leaked in about half of the runs, before each batch checked for a drain.
Deno.test("adversarial: a transaction that ignores its errors leaks nothing across a reset", async () => {
  await using pg = await pgtemp({ snapshot: base, setup: `create table t (v text)` });
  const own = postgres(pg.url, { max: 1, prepare: false, onnotice: () => {} });
  try {
    for (let i = 0; i < 8; i++) {
      let swapped = false;
      const tx = own.begin(async (sql) => {
        while (!swapped) await sql`insert into t (v) values (${"leak"})`.catch(() => {});
        throw new Error("user rollback");
      });
      const ended = assertRejects(() => tx, Error, "user rollback");
      await new Promise((resolve) => setTimeout(resolve, 5 + i));
      await pg.reset();
      await tick();
      swapped = true;
      await ended;
      assertEquals((await pg.sql`select count(*)::int as n from t`)[0].n, 0, `cycle ${i}`);
    }
  } finally {
    await own.end();
  }
});

Deno.test("reset and close let a pg.sql transaction finish", async () => {
  await using pg = await pgtemp({ snapshot: base, setup: `create table t (v text)` });
  for (const end of [() => pg.reset(), () => pg.close()]) {
    const tx = pg.sql.begin(async (sql) => {
      await sql`insert into t (v) values ('a')`;
      await tick();
      return (await sql`select v from t`).length;
    });
    await end();
    assertEquals(await tx, 1);
  }
});

Deno.test("adversarial: overlapping resets and closes run in order", async () => {
  await using pg = await pgtemp({ snapshot: base });
  await Promise.all([pg.reset(), pg.reset()]);
  assertEquals((await pg.sql`select 1 as n`)[0].n, 1);
  await Promise.all([pg.reset(), pg.close(), pg.close()]);
  assertEquals(pg.db.closed, true);
});

Deno.test("adversarial: bad setup SQL names the offending statement", async () => {
  const e = await assertRejects(() =>
    pgtemp({ snapshot: base, setup: [`create table ok (n int)`, `this is not valid sql`] })
  );
  assertStringIncludes((e as Error).message, "this is not valid sql");
});

// Every contrib extension PGlite ships, in one boot, each probed for a real
// value rather than just a successful `create extension`. Order matters:
// earthdistance depends on cube. auto_explain is absent from this table because
// it is a shared_preload_library module with no SQL extension at all — PGlite
// reports `extension "auto_explain" is not available`.
const contribs: [string, Extension, string, string, unknown][] = [
  [
    "amcheck",
    amcheck,
    "amcheck",
    // bt_index_check returns void and raises if the index is corrupt, so an
    // empty string here means the check genuinely ran and passed.
    `select bt_index_check('tree_id_idx')::text as v`,
    "",
  ],
  [
    "bloom",
    bloom,
    "bloom",
    `select count(*)::int as v from pg_am where amname = 'bloom'`,
    1,
  ],
  [
    "btree_gin",
    btree_gin,
    "btree_gin",
    `select count(*)::int as v from pg_opclass where opcname = 'int4_ops'
       and opcmethod = (select oid from pg_am where amname = 'gin')`,
    1,
  ],
  [
    "btree_gist",
    btree_gist,
    "btree_gist",
    `select count(*)::int as v from pg_opclass where opcname = 'gist_int4_ops'`,
    1,
  ],
  ["citext", citext, "citext", `select ('Foo'::citext = 'foo') as v`, true],
  ["cube", cube, "cube", `select (cube(array[1, 2]) -> 1)::int as v`, 1],
  [
    "dict_int",
    dict_int,
    "dict_int",
    `select count(*)::int as v from pg_ts_dict where dictname = 'intdict'`,
    1,
  ],
  [
    "dict_xsyn",
    dict_xsyn,
    "dict_xsyn",
    `select count(*)::int as v from pg_ts_dict where dictname = 'xsyn'`,
    1,
  ],
  [
    "earthdistance",
    earthdistance,
    "earthdistance",
    `select (earth() > 6000000) as v`,
    true,
  ],
  [
    "file_fdw",
    file_fdw,
    "file_fdw",
    `select count(*)::int as v from pg_foreign_data_wrapper where fdwname = 'file_fdw'`,
    1,
  ],
  [
    "fuzzystrmatch",
    fuzzystrmatch,
    "fuzzystrmatch",
    `select levenshtein('kitten', 'sitting') as v`,
    3,
  ],
  ["hstore", hstore, "hstore", `select ('a=>1'::hstore -> 'a') as v`, "1"],
  [
    "intarray",
    intarray,
    "intarray",
    `select (array[1, 2, 3] & array[2, 3, 4])::text as v`,
    "{2,3}",
  ],
  [
    "isn",
    isn,
    "isn",
    `select '978-0-393-04002-9'::isbn13::text as v`,
    "978-0-393-04002-9",
  ],
  [
    "lo",
    lo,
    "lo",
    `select count(*)::int as v from pg_type where typname = 'lo'`,
    1,
  ],
  ["ltree", ltree, "ltree", `select ('a.b.c'::ltree <@ 'a'::ltree) as v`, true],
  [
    "pageinspect",
    pageinspect,
    "pageinspect",
    `select count(*)::int as v from pg_proc where proname = 'page_header'`,
    1,
  ],
  [
    "pg_buffercache",
    pg_buffercache,
    "pg_buffercache",
    `select (count(*) > 0) as v from pg_buffercache`,
    true,
  ],
  [
    "pg_freespacemap",
    pg_freespacemap,
    "pg_freespacemap",
    `select count(*)::int as v from pg_proc where proname = 'pg_freespace'`,
    2,
  ],
  [
    "pg_surgery",
    pg_surgery,
    "pg_surgery",
    `select count(*)::int as v from pg_proc where proname = 'heap_force_kill'`,
    1,
  ],
  [
    "pg_trgm",
    pg_trgm,
    "pg_trgm",
    `select (similarity('word', 'word') = 1) as v`,
    true,
  ],
  [
    "pg_visibility",
    pg_visibility,
    "pg_visibility",
    `select count(*)::int as v from pg_proc where proname = 'pg_visibility_map'`,
    2,
  ],
  [
    "pg_walinspect",
    pg_walinspect,
    "pg_walinspect",
    `select count(*)::int as v from pg_proc where proname = 'pg_get_wal_record_info'`,
    1,
  ],
  [
    "pgcrypto",
    pgcrypto,
    "pgcrypto",
    `select length(digest('x', 'sha256')) as v`,
    32,
  ],
  ["seg", seg, "seg", `select ('1 .. 2'::seg @> '1.5 .. 1.6'::seg) as v`, true],
  [
    "tablefunc",
    tablefunc,
    "tablefunc",
    `select count(*)::int as v
       from connectby('tree', 'id', 'pid', '1', 0) as c(id text, pid text, lvl int)`,
    1,
  ],
  [
    "tcn",
    tcn,
    "tcn",
    `select count(*)::int as v from pg_proc where proname = 'triggered_change_notification'`,
    1,
  ],
  [
    "tsm_system_rows",
    tsm_system_rows,
    "tsm_system_rows",
    `select count(*)::int as v from tree tablesample system_rows(1)`,
    1,
  ],
  [
    "tsm_system_time",
    tsm_system_time,
    "tsm_system_time",
    `select (count(*) >= 0) as v from tree tablesample system_time(100)`,
    true,
  ],
  ["unaccent", unaccent, "unaccent", `select unaccent('héllo') as v`, "hello"],
  [
    "uuid_ossp",
    uuid_ossp,
    `"uuid-ossp"`,
    `select (uuid_generate_v4() is not null) as v`,
    true,
  ],
];

Deno.test("contrib extensions load together and actually work", async () => {
  await using pg = await pgtemp({
    snapshot: base,
    extensions: Object.fromEntries(
      contribs.map(([name, ext]) => [name, ext]),
    ) as Extensions,
    setup: [
      `create table tree (id text, pid text)`,
      `insert into tree values ('1', null)`,
      `create index tree_id_idx on tree (id)`,
      ...contribs.map(([, , create]) => `create extension ${create}`),
    ],
  });

  for (const [name, , , probe, expected] of contribs) {
    const [row] = await pg.sql.unsafe(probe);
    assertEquals(row.v, expected, name);
  }
});

// The fastest of 3 boots and closes, so that one slow run on a loaded host does not fail the test.
const fastest = async (boot: () => Promise<{ close: () => Promise<void> }>) => {
  const ms: number[] = [];
  for (let i = 0; i < 3; i++) {
    const start = performance.now();
    await (await boot()).close();
    ms.push(performance.now() - start);
  }
  return Math.min(...ms);
};
// REVIEW: Time boots on the Mac only. pc's Ryzen 3700X boots ~3x slower than an M4 Pro in CPU time too, so its load is
// not the cause. Alternative: a second pair of limits for pc. It keeps a regression net there, but each host then
// needs its own calibration.
// 300ms and 1000ms are ~3x the snapshot and cold boots on an idle M-series Mac.
for (
  const [name, limit, boot] of [
    ["A pgtemp() from a snapshot boots in 300ms.", 300, () => pgtemp({ snapshot: base })],
    ["A pgtemp() with no snapshot boots in 1000ms.", 1000, () => pgtemp()],
  ] as const
) {
  Deno.test({
    name,
    ignore: Deno.build.os !== "darwin",
    fn: async () => {
      const ms = await fastest(boot);
      if (ms > limit) {
        throw new Error(
          `${name}\n\n  Expected: the fastest of 3 boots within ${limit}ms.\n  Received: ${ms.toFixed(0)}ms.\n\n` +
            `  Likely fix: rerun on an idle Mac. If it still fails, profile pgtemp() in mod.ts.`,
        );
      }
    },
  });
}
