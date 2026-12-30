/**
 * Ack-on-call: a channel push can be dropped by the client without any error (feature off, an old client, a cleared
 * session). The old server marked every polled message delivered at once, so such a message was gone for good.
 * These tests run a scratch broker (temp port, db, token) and the real server over MCP stdio, and prove:
 *   - /poll-messages {peek} reads without marking delivered; a poll without peek keeps the old behaviour;
 *   - /ack-messages marks only the CALLER's own messages;
 *   - a pushed message stays unacked until the session's next tool call, whose result repeats it, then it is acked;
 *   - check_messages returns every unacked message (pushed or not) and acks them.
 */
import { test, expect, beforeAll, afterAll } from "bun:test";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const ROOT = new URL("..", import.meta.url).pathname;
const BUN = process.execPath;
const dir = mkdtempSync(join(tmpdir(), "peers-ack-"));
const PORT = 20000 + Math.floor(Math.random() * 20000);
const URL_ = `http://127.0.0.1:${PORT}`;
const TOKEN_FILE = join(dir, "token");
const ENV = { ...process.env, CLAUDE_PEERS_PORT: String(PORT), CLAUDE_PEERS_DB: join(dir, "peers.db"), CLAUDE_PEERS_TOKEN_FILE: TOKEN_FILE,
              CLAUDE_PEERS_NO_SPAWN: "1", CLAUDE_PEERS_NO_SPAWN_WAIT_S: "5", OPENAI_API_KEY: "" };
let broker: ReturnType<typeof Bun.spawn> | null = null;
let token = "";

async function call(path: string, body: unknown): Promise<any> {
  const r = await fetch(URL_ + path, { method: "POST", headers: { "Content-Type": "application/json", "x-peers-token": token }, body: JSON.stringify(body) });
  return r.json();
}

beforeAll(async () => {
  broker = Bun.spawn([BUN, join(ROOT, "broker.ts")], { env: ENV, stdio: ["ignore", "ignore", "ignore"] });
  for (let i = 0; i < 60; i++) {
    try {
      token = readFileSync(TOKEN_FILE, "utf8").trim();
      const r = await fetch(URL_ + "/health", { headers: { "x-peers-token": token } });
      if (r.ok) return;
    } catch {}
    await Bun.sleep(100);
  }
  throw new Error("scratch broker did not start");
});

afterAll(() => {
  broker?.kill();
  rmSync(dir, { recursive: true, force: true });
});

test("peek reads without marking delivered; ack marks only the caller's own; a plain poll keeps the old behaviour", async () => {
  const a = await call("/register", { pid: process.pid, cwd: "/a", git_root: null, tty: null, summary: "", host: "boxA" });
  const b = await call("/register", { pid: process.pid, cwd: "/b", git_root: null, tty: null, summary: "", host: "boxB" });
  await call("/send-message", { from_id: a.id, to_id: b.id, text: "one" });
  const p1 = await call("/poll-messages", { id: b.id, peek: true });
  const p2 = await call("/poll-messages", { id: b.id, peek: true });
  expect(p1.messages.map((m: any) => m.text)).toEqual(["one"]);
  expect(p2.messages.map((m: any) => m.text)).toEqual(["one"]);                 // still there
  expect((await call("/ack-messages", { id: a.id, ids: [p1.messages[0].id] })).acked).toBe(0);   // not a's message
  expect((await call("/ack-messages", { id: b.id, ids: [p1.messages[0].id] })).acked).toBe(1);
  expect((await call("/poll-messages", { id: b.id, peek: true })).messages).toEqual([]);
  await call("/send-message", { from_id: a.id, to_id: b.id, text: "two" });
  expect((await call("/poll-messages", { id: b.id })).messages.map((m: any) => m.text)).toEqual(["two"]);   // old poll marks
  expect((await call("/poll-messages", { id: b.id, peek: true })).messages).toEqual([]);
});

/** the real server over MCP stdio, push forced on (= the case where the client may silently drop the push) */
class Session {
  proc = Bun.spawn([BUN, join(ROOT, "server.ts")], { env: { ...ENV, CLAUDE_PEERS_FORCE_PUSH: "1", CLAUDE_PEERS_HOST: "nodeX" },
                                                    stdin: "pipe", stdout: "pipe", stderr: "ignore", cwd: dir });
  buf = ""; msgs: any[] = []; nextId = 1;
  constructor() { this.read(); }
  async read() {
    const rd = this.proc.stdout.getReader(); const dec = new TextDecoder();
    for (;;) {
      const { value, done } = await rd.read(); if (done) return;
      this.buf += dec.decode(value);
      let i; while ((i = this.buf.indexOf("\n")) >= 0) { const ln = this.buf.slice(0, i); this.buf = this.buf.slice(i + 1); if (ln.trim()) this.msgs.push(JSON.parse(ln)); }
    }
  }
  send(o: any) { this.proc.stdin.write(JSON.stringify(o) + "\n"); this.proc.stdin.flush(); }
  async request(method: string, params: any): Promise<any> {
    const id = this.nextId++; this.send({ jsonrpc: "2.0", id, method, params });
    for (let i = 0; i < 100; i++) { const r = this.msgs.find((m) => m.id === id); if (r) return r; await Bun.sleep(100); }
    throw new Error(`no answer to ${method}`);
  }
  pushes(): any[] { return this.msgs.filter((m) => m.method === "notifications/claude/channel"); }
  async init() {
    await this.request("initialize", { protocolVersion: "2024-11-05", capabilities: {}, clientInfo: { name: "t", version: "1" } });
    this.send({ jsonrpc: "2.0", method: "notifications/initialized" });
  }
  tool(name: string, args: any = {}) { return this.request("tools/call", { name, arguments: args }); }
}

async function waitFor(f: () => boolean, ms = 8000) { const end = Date.now() + ms; while (Date.now() < end) { if (f()) return true; await Bun.sleep(100); } return false; }

test("a pushed message stays unacked until the next tool call, which repeats it; check_messages returns + acks the rest", async () => {
  const s = new Session();
  await s.init();
  const sender = await call("/register", { pid: process.pid, cwd: "/s", git_root: null, tty: null, summary: "sender", host: "boxS" });
  let me = "";
  // find the server's own peer id (host nodeX)
  for (let i = 0; i < 80 && !me; i++) {
    const peers = await call("/list-peers", { scope: "machine", cwd: "/", git_root: null });
    me = (peers.find((p: any) => p.host === "nodeX") || {}).id || "";
    if (!me) await Bun.sleep(100);
  }
  expect(me).not.toBe("");
  await call("/send-message", { from_id: sender.id, to_id: me, text: "PUSH-ONE" });
  expect(await waitFor(() => s.pushes().some((p) => p.params?.content === "PUSH-ONE"))).toBe(true);
  await Bun.sleep(1500);                                                     // more polls: pushed once, never re-pushed
  expect(s.pushes().filter((p) => p.params?.content === "PUSH-ONE").length).toBe(1);
  expect((await call("/poll-messages", { id: me, peek: true })).messages.map((m: any) => m.text)).toEqual(["PUSH-ONE"]);   // still unacked
  const r = await s.tool("set_summary", { summary: "busy" });               // any tool call = the session is reading again
  const txt = r.result.content.map((c: any) => c.text).join("\n");
  expect(txt).toContain("also delivered");
  expect(txt).toContain("PUSH-ONE");
  expect((await call("/poll-messages", { id: me, peek: true })).messages).toEqual([]);   // acked now
  const r2 = await s.tool("set_summary", { summary: "busy2" });             // shown once only
  expect(r2.result.content.map((c: any) => c.text).join("\n")).not.toContain("PUSH-ONE");
  await call("/send-message", { from_id: sender.id, to_id: me, text: "TWO" });
  await waitFor(() => s.pushes().some((p) => p.params?.content === "TWO"));
  const cm = await s.tool("check_messages");
  expect(cm.result.content[0].text).toContain("TWO");
  expect((await call("/poll-messages", { id: me, peek: true })).messages).toEqual([]);
  const r3 = await s.tool("set_summary", { summary: "busy3" });             // check_messages acked it: no repeat
  expect(r3.result.content.map((c: any) => c.text).join("\n")).not.toContain("TWO");
  s.proc.kill();
}, 30000);
