#!/usr/bin/env bun
/**
 * claude-peers broker daemon
 *
 * A singleton HTTP server on localhost:7899 backed by SQLite.
 * Tracks all registered Claude Code peers and routes messages between them.
 *
 * Auto-launched by the MCP server if not already running.
 * Run directly: bun broker.ts
 */

import { Database } from "bun:sqlite";
import type {
  RegisterRequest,
  RegisterResponse,
  HeartbeatRequest,
  HeartbeatResponse,
  SetSummaryRequest,
  ListPeersRequest,
  SendMessageRequest,
  PollMessagesRequest,
  PollMessagesResponse,
  AckMessagesRequest,
  Peer,
  Message,
} from "./shared/types.ts";
import { loadOrCreateToken, tokenOk, TOKEN_HEADER } from "./shared/auth.ts";
import { hostname } from "node:os";

const PORT = parseInt(process.env.CLAUDE_PEERS_PORT ?? "7899", 10);
const DB_PATH = process.env.CLAUDE_PEERS_DB ?? `${process.env.HOME}/.claude-peers.db`;

// Remote peers (another machine reaching this broker through a forwarded port) register with a host name.
// Their pid means nothing here: kill(pid, 0) would reap them within 30 s, or keep a dead one alive when the
// number collides with a local process. Their liveness = heartbeat age instead (heartbeat every 15 s).
const LOCAL_HOST = hostname();
const REMOTE_STALE_MS = parseInt(process.env.CLAUDE_PEERS_REMOTE_STALE_S ?? "120", 10) * 1000;

// --- Database setup ---

const db = new Database(DB_PATH);
db.run("PRAGMA journal_mode = WAL");
db.run("PRAGMA busy_timeout = 3000");

db.run(`
  CREATE TABLE IF NOT EXISTS peers (
    id TEXT PRIMARY KEY,
    pid INTEGER NOT NULL,
    cwd TEXT NOT NULL,
    git_root TEXT,
    tty TEXT,
    summary TEXT NOT NULL DEFAULT '',
    registered_at TEXT NOT NULL,
    last_seen TEXT NOT NULL
  )
`);

db.run(`
  CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    from_id TEXT NOT NULL,
    to_id TEXT NOT NULL,
    text TEXT NOT NULL,
    sent_at TEXT NOT NULL,
    delivered INTEGER NOT NULL DEFAULT 0,
    FOREIGN KEY (from_id) REFERENCES peers(id),
    FOREIGN KEY (to_id) REFERENCES peers(id)
  )
`);

// Older databases have no host column: add it (NULL = a local peer, the old behaviour).
if (!(db.query("PRAGMA table_info(peers)").all() as { name: string }[]).some((c) => c.name === "host")) {
  db.run("ALTER TABLE peers ADD COLUMN host TEXT");
}

/** A local host name (or none) is stored as NULL, so local rows look exactly like before. */
function normHost(host: string | null | undefined): string | null {
  return host && host !== LOCAL_HOST ? host : null;
}

/** Local peer: its process exists (signal 0 checks, never kills). Remote peer: a heartbeat within REMOTE_STALE_MS. */
function peerAlive(p: { pid: number; host?: string | null; last_seen: string }): boolean {
  if (p.host) {
    const seen = Date.parse(p.last_seen);
    return Number.isFinite(seen) && Date.now() - seen <= REMOTE_STALE_MS;
  }
  try {
    process.kill(p.pid, 0);
    return true;
  } catch {
    return false;
  }
}

// Clean up stale peers (dead local PIDs, silent remote peers) on startup
function cleanStalePeers() {
  const peers = db.query("SELECT id, pid, host, last_seen FROM peers").all() as {
    id: string; pid: number; host: string | null; last_seen: string;
  }[];
  for (const peer of peers) {
    if (!peerAlive(peer)) {
      db.run("DELETE FROM peers WHERE id = ?", [peer.id]);
      db.run("DELETE FROM messages WHERE to_id = ? AND delivered = 0", [peer.id]);
    }
  }
}

cleanStalePeers();

// Periodically clean stale peers (every 30s)
setInterval(cleanStalePeers, 30_000);

// --- Prepared statements ---

const insertPeer = db.prepare(`
  INSERT INTO peers (id, pid, cwd, git_root, tty, summary, registered_at, last_seen, host)
  VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
`);

const updateLastSeen = db.prepare(`
  UPDATE peers SET last_seen = ? WHERE id = ?
`);

const updateSummary = db.prepare(`
  UPDATE peers SET summary = ? WHERE id = ?
`);

const deletePeer = db.prepare(`
  DELETE FROM peers WHERE id = ?
`);

const selectAllPeers = db.prepare(`
  SELECT * FROM peers
`);

const selectPeersByDirectory = db.prepare(`
  SELECT * FROM peers WHERE cwd = ?
`);

const selectPeersByGitRoot = db.prepare(`
  SELECT * FROM peers WHERE git_root = ?
`);

const insertMessage = db.prepare(`
  INSERT INTO messages (from_id, to_id, text, sent_at, delivered)
  VALUES (?, ?, ?, ?, 0)
`);

const selectUndelivered = db.prepare(`
  SELECT * FROM messages WHERE to_id = ? AND delivered = 0 ORDER BY sent_at ASC
`);

const markDelivered = db.prepare(`
  UPDATE messages SET delivered = 1 WHERE id = ?
`);

// --- Generate peer ID ---

function generateId(): string {
  const chars = "abcdefghijklmnopqrstuvwxyz0123456789";
  let id = "";
  for (let i = 0; i < 8; i++) {
    id += chars[Math.floor(Math.random() * chars.length)];
  }
  return id;
}

// --- Request handlers ---

function handleRegister(body: RegisterRequest): RegisterResponse {
  const id = generateId();
  const now = new Date().toISOString();

  const host = normHost(body.host);

  // Remove any existing registration for this PID on the SAME host (re-registration);
  // a remote pid never replaces a local peer that happens to have the same number.
  const existing = db.query("SELECT id FROM peers WHERE pid = ? AND host IS ?").get(body.pid, host) as { id: string } | null;
  if (existing) {
    deletePeer.run(existing.id);
  }

  insertPeer.run(id, body.pid, body.cwd, body.git_root, body.tty, body.summary, now, now, host);
  return { id };
}

function handleHeartbeat(body: HeartbeatRequest): HeartbeatResponse {
  const r = updateLastSeen.run(new Date().toISOString(), body.id);
  return { ok: true, known: r.changes > 0 };
}

function handleSetSummary(body: SetSummaryRequest): void {
  updateSummary.run(body.summary, body.id);
}

function handleListPeers(body: ListPeersRequest): Peer[] {
  let peers: Peer[];

  switch (body.scope) {
    case "machine":
      peers = selectAllPeers.all() as Peer[];
      break;
    case "directory":
      peers = selectPeersByDirectory.all(body.cwd) as Peer[];
      break;
    case "repo":
      if (body.git_root) {
        peers = selectPeersByGitRoot.all(body.git_root) as Peer[];
      } else {
        // No git root, fall back to directory
        peers = selectPeersByDirectory.all(body.cwd) as Peer[];
      }
      break;
    default:
      peers = selectAllPeers.all() as Peer[];
  }

  // Exclude the requesting peer
  if (body.exclude_id) {
    peers = peers.filter((p) => p.id !== body.exclude_id);
  }

  // Verify each peer is still alive (local: its process; remote: its heartbeat age)
  return peers.filter((p) => {
    if (peerAlive(p)) return true;
    deletePeer.run(p.id); // Clean up dead peer
    return false;
  });
}

function handleSendMessage(body: SendMessageRequest): { ok: boolean; error?: string } {
  // Verify target exists
  const target = db.query("SELECT id FROM peers WHERE id = ?").get(body.to_id) as { id: string } | null;
  if (!target) {
    return { ok: false, error: `Peer ${body.to_id} not found` };
  }

  insertMessage.run(body.from_id, body.to_id, body.text, new Date().toISOString());
  return { ok: true };
}

function handlePollMessages(body: PollMessagesRequest): PollMessagesResponse {
  const messages = selectUndelivered.all(body.id) as Message[];

  // peek = read without marking delivered: the server pushes them and acks only once the session has seen them
  // (/ack-messages); an old server (no peek) keeps the old behaviour: marked delivered at the poll
  if (!body.peek) {
    for (const msg of messages) {
      markDelivered.run(msg.id);
    }
  }

  return { messages };
}

const markDeliveredFor = db.prepare(`
  UPDATE messages SET delivered = 1 WHERE id = ? AND to_id = ?
`);

function handleAckMessages(body: AckMessagesRequest): { acked: number } {
  let acked = 0;
  for (const mid of Array.isArray(body.ids) ? body.ids : []) {
    if (Number.isInteger(mid)) acked += markDeliveredFor.run(mid, body.id).changes;   // only the caller's own messages
  }
  return { acked };
}

function handleUnregister(body: { id: string }): void {
  deletePeer.run(body.id);
}

// --- HTTP Server ---

const TOKEN = loadOrCreateToken();   // ADAMX S8: every request must carry it

Bun.serve({
  port: PORT,
  hostname: "127.0.0.1",
  async fetch(req) {
    const url = new URL(req.url);
    const path = url.pathname;

    // ADAMX S8: a browser page always sends Origin -> never a peer. Then the shared secret, health included.
    if (req.headers.get("origin")) {
      return Response.json({ error: "browser requests refused" }, { status: 403 });
    }
    if (!tokenOk(req.headers.get(TOKEN_HEADER), TOKEN)) {
      return Response.json({ error: "missing or wrong peers token" }, { status: 401 });
    }

    if (req.method !== "POST") {
      if (path === "/health") {
        return Response.json({ status: "ok", peers: (selectAllPeers.all() as Peer[]).length });
      }
      return new Response("claude-peers broker", { status: 200 });
    }

    try {
      const body = await req.json();

      switch (path) {
        case "/register":
          return Response.json(handleRegister(body as RegisterRequest));
        case "/heartbeat":
          return Response.json(handleHeartbeat(body as HeartbeatRequest));
        case "/set-summary":
          handleSetSummary(body as SetSummaryRequest);
          return Response.json({ ok: true });
        case "/list-peers":
          return Response.json(handleListPeers(body as ListPeersRequest));
        case "/send-message":
          return Response.json(handleSendMessage(body as SendMessageRequest));
        case "/poll-messages":
          return Response.json(handlePollMessages(body as PollMessagesRequest));
        case "/ack-messages":
          return Response.json(handleAckMessages(body as AckMessagesRequest));
        case "/unregister":
          handleUnregister(body as { id: string });
          return Response.json({ ok: true });
        default:
          return Response.json({ error: "not found" }, { status: 404 });
      }
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e);
      return Response.json({ error: msg }, { status: 500 });
    }
  },
});

console.error(`[claude-peers broker] listening on 127.0.0.1:${PORT} (db: ${DB_PATH})`);
