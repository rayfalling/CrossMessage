/**
 * CrossMessage protocol v1 wire types (JSON codec only) plus the minimal
 * DeepSeek Harness (Cordis) plugin interfaces this adapter relies on.
 *
 * Protocol reference: protocol/v1.md in the CrossMessage repository.
 * The DSH surface is intentionally structural: the plugin only uses the
 * fields it needs, so it does not depend on a DSH type package.
 */

// ---------------------------------------------------------------------------
// CrossMessage protocol v1
// ---------------------------------------------------------------------------

export type Codec = "json" | "msgpack";

export interface AgentComponents {
  machine: string;
  harness: string;
  name: string;
}

export interface HelloAgent {
  machine: string;
  harness: string;
  name: string;
  /** Stable id claim (v2), used to reconcile a rename across reconnect. */
  id?: string;
  /** Rooms to join at registration (v2). */
  rooms?: string[];
  /** Opaque host session reference used for wake (v2). */
  session?: string;
  cwd?: string | null;
  ip?: string | null;
  port?: number | null;
  caps?: string[];
}

export interface HelloFrame {
  t: "hello";
  protocol: 1 | 2;
  token?: string;
  credential?: string;
  codecs: Codec[];
  agent: HelloAgent;
}

export interface AgentSummary {
  id: string;
  address: string;
  machine: string;
  harness: string;
  name: string;
  status: string;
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
  features?: string[];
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
  /** Hindsight-compatible hint: subagent sessions are still regular sessions. */
  origin?: string;
  [key: string]: unknown;
}

export interface DshSession {
  header: DshSessionHeader;
  [key: string]: unknown;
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
