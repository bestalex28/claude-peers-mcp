// Unique ID for each Claude Code instance (generated on registration)
export type PeerId = string;

export interface Peer {
  id: PeerId;
  pid: number;
  cwd: string;
  git_root: string | null;
  tty: string | null;
  summary: string;
  registered_at: string; // ISO timestamp
  last_seen: string; // ISO timestamp
  // Remote peers (another machine reaching this broker through a forwarded port) carry their host name.
  // null = a peer on the broker's own machine (liveness by pid, as before).
  host?: string | null;
}

export interface Message {
  id: number;
  from_id: PeerId;
  to_id: PeerId;
  text: string;
  sent_at: string; // ISO timestamp
  delivered: boolean;
}

// --- Broker API types ---

export interface RegisterRequest {
  pid: number;
  cwd: string;
  git_root: string | null;
  tty: string | null;
  summary: string;
  // Set by a peer on ANOTHER machine (env CLAUDE_PEERS_HOST): its pid means nothing to the broker's kill(pid, 0).
  host?: string | null;
}

export interface RegisterResponse {
  id: PeerId;
}

export interface HeartbeatRequest {
  id: PeerId;
}

export interface HeartbeatResponse {
  ok: boolean;
  // false = the broker has no row for this id any more (a remote peer reaped after a link gap): register again.
  known?: boolean;
}

export interface SetSummaryRequest {
  id: PeerId;
  summary: string;
}

export interface ListPeersRequest {
  scope: "machine" | "directory" | "repo";
  // The requesting peer's context (used for filtering)
  cwd: string;
  git_root: string | null;
  exclude_id?: PeerId;
}

export interface SendMessageRequest {
  from_id: PeerId;
  to_id: PeerId;
  text: string;
}

export interface PollMessagesRequest {
  id: PeerId;
  // true = read only; the server acks with /ack-messages once the session has seen them (never lost to a skipped push)
  peek?: boolean;
}

export interface AckMessagesRequest {
  id: PeerId;
  ids: number[];
}

export interface PollMessagesResponse {
  messages: Message[];
}
