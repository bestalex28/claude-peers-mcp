/**
 * Remote-host peers (a peer on another machine reaching the broker through a forwarded port).
 *
 * Plain English: the broker used to judge every peer by kill(pid, 0) on its OWN machine. A peer on another
 * machine has a pid that means nothing here: it was reaped within 30 s, and a pid that happened to match a
 * local process could even replace that local peer's registration. These tests run a scratch broker
 * (temp port, db, token) and prove: remote peers live by heartbeat age, never collide with local pids,
 * an old database gains the host column without losing rows, and a server told never to spawn a private
 * broker (CLAUDE_PEERS_NO_SPAWN=1) fails loud instead.
 */
import { test, expect, beforeAll, afterAll } from "bun:test";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir, hostname } from "node:os";
import { join } from "node:path";
import { Database } from "bun:sqlite";

const ROOT = new URL("..", import.meta.url).pathname;
const BUN = process.execPath;
const dir = mkdtempSync(join(tmpdir(), "peers-remote-"));
const PORT = 20000 + Math.floor(Math.random() * 20000);
const URL_ = `http://127.0.0.1:${PORT}`;
const TOKEN_FILE = join(dir, "token");
const DB = join(dir, "peers.db");
let broker: ReturnType<typeof Bun.spawn> | null = null;
let token = "";

async function call(path: string, body: unknown): Promise<any> {
  const r = await fetch(URL_ + path, {
    method: "POST",
    headers: { "Content-Type": "application/json", "x-peers-token": token },
    body: JSON.stringify(body),
  });
  return r.json();
}

async function waitUp(url: string, tok: () => string, ms = 6000): Promise<boolean> {
  const end = Date.now() + ms;
  while (Date.now() < end) {
    try {
      const r = await fetch(url + "/health", { headers: { "x-peers-token": tok() }, signal: AbortSignal.timeout(500) });
      if (r.ok) return true;
    } catch {}
    await Bun.sleep(100);
  }
  return false;
}

beforeAll(async () => {
  // An OLD-schema database with one live local row: the broker must add the host column and keep the row.
  const db = new Database(DB);
  db.run(`CREATE TABLE peers (id TEXT PRIMARY KEY, pid INTEGER NOT NULL, cwd TEXT NOT NULL, git_root TEXT, tty TEXT,
          summary TEXT NOT NULL DEFAULT '', registered_at TEXT NOT NULL, last_seen TEXT NOT NULL)`);
  const now = new Date().toISOString();
  db.run("INSERT INTO peers VALUES ('oldlocal', ?, '/x', NULL, NULL, 'old row', ?, ?)", [process.pid, now, now]);
  db.close();
  broker = Bun.spawn([BUN, join(ROOT, "broker.ts")], {
    env: { ...process.env, CLAUDE_PEERS_PORT: String(PORT), CLAUDE_PEERS_DB: DB, CLAUDE_PEERS_TOKEN_FILE: TOKEN_FILE,
           CLAUDE_PEERS_REMOTE_STALE_S: "3" },
    stdio: ["ignore", "ignore", "ignore"],
  });
  const ok = await waitUp(URL_, () => { try { return readFileSync(TOKEN_FILE, "utf8").trim(); } catch { return ""; } });
  expect(ok).toBe(true);
  token = readFileSync(TOKEN_FILE, "utf8").trim();
});

afterAll(() => {
  broker?.kill();
  rmSync(dir, { recursive: true, force: true });
});

const list = async () => (await call("/list-peers", { scope: "machine", cwd: "/", git_root: null })) as any[];

test("old database: host column added, the live local row kept", async () => {
  const peers = await list();
  const old = peers.find((p) => p.id === "oldlocal");
  expect(old).toBeTruthy();
  expect(old.host).toBeNull();
});

test("remote peer lives by heartbeat, not by kill(pid, 0); reaped when silent; heartbeat then says known:false", async () => {
  const deadPid = 2147480000; // no such local process
  const { id } = await call("/register", { pid: deadPid, cwd: "/r", git_root: null, tty: null, summary: "remote", host: "otherbox" });
  expect((await list()).some((p) => p.id === id && p.host === "otherbox")).toBe(true);
  await Bun.sleep(1500);
  expect((await call("/heartbeat", { id })).known).toBe(true);
  await Bun.sleep(2000); // 2 s after the beat < 3 s stale
  expect((await list()).some((p) => p.id === id)).toBe(true);
  await Bun.sleep(2000); // 4 s silent > 3 s
  expect((await list()).some((p) => p.id === id)).toBe(false);
  expect(await call("/heartbeat", { id })).toEqual({ ok: true, known: false });
}, 15000);

test("a remote pid equal to a local peer's pid never replaces the local registration", async () => {
  const local = await call("/register", { pid: process.pid, cwd: "/l", git_root: null, tty: null, summary: "local" });
  const remote = await call("/register", { pid: process.pid, cwd: "/r", git_root: null, tty: null, summary: "remote", host: "otherbox" });
  const ids = (await list()).map((p) => p.id);
  expect(ids).toContain(local.id);
  expect(ids).toContain(remote.id);
  // same host + same pid = a re-registration (replaces), as before
  const again = await call("/register", { pid: process.pid, cwd: "/r", git_root: null, tty: null, summary: "remote2", host: "otherbox" });
  const ids2 = (await list()).map((p) => p.id);
  expect(ids2).toContain(again.id);
  expect(ids2).not.toContain(remote.id);
  expect(ids2).toContain(local.id);
});

test("a host equal to the broker's own host name is a local peer (judged by pid)", async () => {
  const { id } = await call("/register", { pid: 2147480001, cwd: "/h", git_root: null, tty: null, summary: "", host: hostname() });
  expect((await list()).some((p) => p.id === id)).toBe(false); // dead local pid = reaped at once
});

test("messages still route to a remote peer", async () => {
  const a = await call("/register", { pid: process.pid, cwd: "/a", git_root: null, tty: null, summary: "", host: "boxA" });
  const b = await call("/register", { pid: process.pid, cwd: "/b", git_root: null, tty: null, summary: "", host: "boxB" });
  expect((await call("/send-message", { from_id: a.id, to_id: b.id, text: "hi" })).ok).toBe(true);
  const got = await call("/poll-messages", { id: b.id });
  expect(got.messages.map((m: any) => m.text)).toEqual(["hi"]);
});

test("CLAUDE_PEERS_NO_SPAWN=1: no broker on the port = exit 1, loud, and no private broker started", async () => {
  const freePort = PORT + 1;
  const t0 = Date.now();
  const srv = Bun.spawn([BUN, join(ROOT, "server.ts")], {
    // CLAUDE_PEERS_DB too: code WITHOUT the fix spawns a broker here, and it must never open the live default db
    env: { ...process.env, CLAUDE_PEERS_PORT: String(freePort), CLAUDE_PEERS_TOKEN_FILE: TOKEN_FILE, CLAUDE_PEERS_DB: join(dir, "nospawn.db"),
           CLAUDE_PEERS_NO_SPAWN: "1", CLAUDE_PEERS_NO_SPAWN_WAIT_S: "2", CLAUDE_PEERS_HOST: "otherbox" },
    stdin: "pipe", stdout: "pipe", stderr: "pipe",
  });
  const code = await srv.exited;
  const err = await new Response(srv.stderr).text();
  expect(code).toBe(1);
  expect(err).toContain("refusing to start a private broker");
  expect(Date.now() - t0).toBeLessThan(10000);
  expect(await waitUp(`http://127.0.0.1:${freePort}`, () => token, 1500)).toBe(false);
}, 15000);
