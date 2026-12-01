/**
 * CrossMessage protocol wire types (v1 and v2) plus the minimal DeepSeek
 * Harness (Cordis) plugin interfaces this adapter relies on.
 *
 * Protocol reference: protocol/v1.md and protocol/v2.md in the CrossMessage
 * repository.  The trust-model revision (2026-11-30) removes the per-agent
 * `credential`: `CM_TOKEN` carries the shared global token or a role token.
 *
 * The DSH surface is intentionally structural: the plugin only uses the
 * fields it needs, so it does not depend on a DSH type package.
 */

// ---------------------------------------------------------------------------
// CrossMessage protocol
// ---------------------------------------------------------------------------

export type Codec = "json" | "msgpack";
export type Role = "member" | "leader";

export interface AgentComponents {
  machine: string;
  harness: string;
  name: string;
}

export interface HelloAgent {
  machine: string;
  harness: string;
  name: string;
  /** Stable id claim, used to reconcile a rename across reconnect (v2). */
  id?: string;
  /** Rooms to join at registration (v2). */
  rooms?: string[];
  /** Opaque host session reference used for wake (v2). */
  session?: string;
  /** Hub-issued headless binding proof (v2). */
  session_secret?: string;
  cwd?: string | null;
  ip?: string | null;
  port?: number | null;
  caps?: string[];
}

export interface HelloFrame {
  t: "hello";
  protocol: 1 | 2;
  /** Shared global token or credential-mode role token. */
  token: string;
  codecs: Codec[];
  agent: HelloAgent;
  /** Optional role request; may only lower the token's role (v2). */
  requested_role?: Role;
}

export interface AgentSummary {
  id: string;
  address: string;
  machine: string;
  harness: string;
  name: string;
  status: string;
  role?: Role;
  last_seen: number;
  ip?: string | null;
  port?: number | null;
}

export type AgentStatus = "idle" | "busy";

export interface WelcomeFrame {
  t: "welcome";
  agent_id: string;
  protocol: number;
  codec: string;
  /** Effective role computed by the Hub (v2). */
  role?: Role;
  /** Negotiated protocol features (v2). */
  features?: string[];
  /** First-bind proof for a headless session without a stable session id. */
  session_secret?: string;
  rooms?: string[];
  agents: AgentSummary[];
  pending: number;
}

export type Target =
  | { kind: "agent"; id?: string; name?: string }
  | { kind: "room"; name: string }
  | { kind: "broadcast" };

export type MessageKind = "text" | "task" | "result" | "notice" | "file";

export interface TextBody {
  text: string;
}

export interface FileBody {
  file_id: string;
  name: string;
  size: number;
  sha256: string;
}

export type MessageBody = TextBody | FileBody;

export interface Envelope {
  id: string;
  seq: number;
  from: string;
  from_id: string;
  to: Target;
  kind: MessageKind;
  thread_id: string | null;
  reply_to: string | null;
  sent_at: number;
  expires_at: number | null;
  ack_required: boolean;
  body: MessageBody;
}

export interface RoomCursor {
  name: string;
  seq: number;
}

/** The `msg` object of a client `send` frame. Server-assigned fields are omitted. */
export interface SendInput {
  to: Target;
  kind: MessageKind;
  body: MessageBody;
  thread_id?: string | null;
  reply_to?: string | null;
  expires_at?: number | null;
  ack_required?: boolean;
}

export interface MsgFrame {
  t: "msg";
  msg: Envelope;
}

export interface AckFrame {
  t: "ack";
  ids: string[];
  rooms: RoomCursor[];
}

export interface PresenceFrame {
  t: "presence";
  agents: AgentSummary[];
}

export type RoomAction = "join" | "leave" | "list";
export type RoomActionReply = "joined" | "left" | "list";

export interface RoomFrame {
  t: "room";
  action: RoomActionReply;
  name: string;
  members: string[];
}

export interface PongFrame {
  t: "pong";
  ts: number;
}

export interface ErrorFrame {
  t: "error";
  code: string;
  message: string;
}

export type SendStatus = "accepted" | "rejected";

export interface SendResultFrame {
  t: "send_result";
  request_id?: string;
  status: SendStatus;
  envelope_id?: string;
  seq?: number;
  to?: Target;
  code?: string;
  message?: string;
}

export type RenameStatus = "renamed" | "rejected";

export interface RenameResultFrame {
  t: "rename_result";
  request_id?: string;
  status: RenameStatus;
  changed: boolean;
  agent_id: string;
  address: string;
  previous_address: string;
  code?: string;
  message?: string;
}

export interface LookupMatch {
  id: string;
  address: string;
  machine: string;
  harness: string;
  name: string;
  online: boolean;
  wakeable: boolean;
  host?: string;
  last_seen: number;
}

export interface LookupResultFrame {
  t: "lookup_result";
  request_id?: string;
  truncated: boolean;
  matches: LookupMatch[];
}

export interface CreateInput {
  machine: string;
  harness: string;
  cwd: string;
  prompt: string;
  rooms?: string[];
  name?: string;
  model?: string;
  params?: Record<string, unknown>;
}

export interface CreateResult {
  launch_id?: string;
  request_id?: string;
  proxy_id?: string;
  state?: string;
  [key: string]: unknown;
}

export interface WakeResult {
  launch_id?: string;
  request_id?: string;
  state?: string;
  [key: string]: unknown;
}

export type ServerFrame =
  | WelcomeFrame
  | MsgFrame
  | AckFrame
  | PresenceFrame
  | RoomFrame
  | PongFrame
  | ErrorFrame
  | SendResultFrame
  | RenameResultFrame
  | LookupResultFrame;

export interface FileMeta {
  file_id: string;
  name: string;
  size: number;
  sha256: string;
  content_type?: string;
}

export interface DownloadResult {
  path: string;
  size: number;
  sha256: string;
}

// ---------------------------------------------------------------------------
// DeepSeek Harness (Cordis) plugin surface — structural subset
// ---------------------------------------------------------------------------

export interface DshSessionHeader {
  id: string;
  /** Working directory, when the host exposes it. */
  cwd?: string;
  /** Parent session for a teammate/subagent session (v2 lineage). */
  parentSession?: string;
  /** `subagent` for a child session (v2 lineage). */
  origin?: string;
  /** Delegation depth; `> 0` marks a child session (v2 lineage). */
  delegationDepth?: number;
  [key: string]: unknown;
}

export interface DshSessionEvent {
  seq?: number;
  time?: number;
  type: string;
  data?: unknown;
  [key: string]: unknown;
}

export interface DshSession {
  id?: string;
  header: DshSessionHeader;
  snapshotEvents?(offset?: number): Iterable<DshSessionEvent>;
  [key: string]: unknown;
}

export interface DshAgentErrorContext {
  agent?: DshAgent;
  turn?: number;
  step?: number;
  error?: unknown;
}

export interface DshAgent {
  session: DshSession;
}

export interface DshContentBlock {
  type: string;
  text?: string;
  [key: string]: unknown;
}

/**
 * The message shape accepted by DSH's `agent/pre-step` decision. The adapter
 * only appends an injection message; existing messages are passed through.
 */
export interface DshMessage {
  id: string;
  role: string;
  content: DshContentBlock[];
  source?: { kind: string; form?: string; [key: string]: unknown };
  [key: string]: unknown;
}

export interface DshStepDecision {
  kind: string;
  messages?: DshMessage[];
  [key: string]: unknown;
}

export type DshNext = () => Promise<DshStepDecision>;

export interface DshSessionHookContext {
  agent: DshAgent;
  signal?: AbortSignal;
}

export interface DshToolExec {
  agent?: DshAgent;
  [key: string]: unknown;
}

export interface DshToolSpec {
  name: string;
  description: string;
  parameters: Record<string, unknown>;
  output: {
    schema: Record<string, unknown>;
    render: (args: unknown, value: string) => DshContentBlock[];
  };
  execute(
    args: Record<string, string | undefined>,
    exec?: DshToolExec,
  ): Promise<string>;
}

export interface DshToolContext {
  tools: {
    register(spec: DshToolSpec): void;
    schemas?(): Array<{ name?: string }>;
  };
}

/** The live-agent operations the plugin uses to wake a session. */
export interface DshAgentHandle {
  followup(message: DshMessage): void;
}

export interface DshAgentsService {
  get(id: string): DshAgentHandle | undefined;
}

export interface DshPluginContext {
  /** Live agent registry (Cordis `agents` service). */
  agents?: DshAgentsService;
  on(
    event: string,
    handler: (...args: any[]) => unknown,
    options?: { prepend?: boolean },
  ): void;
  inject(names: string[], fn: (ctx: DshToolContext) => void): void;
}
