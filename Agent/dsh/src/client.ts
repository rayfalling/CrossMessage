/**
 * CrossMessage Hub client for the DSH adapter.
 *
 * - WebSocket control plane (`/ws`), protocol 2 by default (both trust
 *   policies) with MessagePack negotiated and JSON fallback.  `protocol: 1` is
 *   the legacy shared-trust path.
 * - HTTP file/agent plane (`/files`, `/api/create`, `/api/agents/{id}/wake`)
 *   with the same bearer `CM_TOKEN`.
 * - The token is sent only in the `hello` frame and in HTTP authorization
 *   headers; it is never logged.
 */

import { createHash, randomUUID } from "node:crypto";
import { mkdir, readFile, rename, unlink, writeFile } from "node:fs/promises";
import { basename, dirname } from "node:path";
import { decode as msgpackDecode, encode as msgpackEncode } from "@msgpack/msgpack";
import type {
  AckFrame,
  AgentStatus,
  AgentSummary,
  Codec,
  CreateInput,
  CreateResult,
  DownloadResult,
  Envelope,
  FileMeta,
  HelloAgent,
  HelloFrame,
  LookupResultFrame,
  RenameResultFrame,
  Role,
  RoomAction,
  RoomCursor,
  RoomFrame,
  SendInput,
  SendResultFrame,
  ServerFrame,
  WakeResult,
  WelcomeFrame,
} from "./types.js";
import {
  isFileBody,
  isValidComponent,
  isValidRoomName,
  parseAgentAddress,
} from "./format.js";

export type LogLevel = "debug" | "info" | "warn" | "error";

/**
 * Optional logger. Callers must never pass secrets here; this adapter never
 * includes the hub token in a log message.
 */
export type Logger = (
  level: LogLevel,
  message: string,
  extra?: Record<string, unknown>,
) => void;

export interface HubClientOptions {
  /** `ws://host:port`, `http://host:port`, or bare `host:port`. */
  hub: string;
  /**
   * `CM_TOKEN`: the shared global token in `shared`, or a role token
   * (`cm2_...`) in `credential`.
   */
  token: string;
  machine: string;
  harness: string;
  name: string;
  /** Wire protocol. Default 2; `1` is the legacy shared-trust fallback. */
  protocol?: 1 | 2;
  /** Ask for a lower role than the token grants (`member`/`leader`). */
  requestedRole?: Role;
  /** Headless binding proof issued by the Hub (or injected by cm-proxy). */
  sessionSecret?: string;
  /** Codec preference; defaults to msgpack+json for protocol 2, else json. */
  codecs?: Codec[];
  /** Rooms to join at registration (protocol 2). */
  rooms?: string[];
  /** Opaque session reference for wake (protocol 2). */
  session?: string;
  cwd?: string;
  ip?: string;
  caps?: string[];
  /** Default 15000 ms. */
  pingIntervalMs?: number;
  /** Default 30000 ms. */
  connectTimeoutMs?: number;
  /** Default 10000 ms; used for room join/leave/list correlation. */
  requestTimeoutMs?: number;
  /** Default 5000 ms; how long `send` waits for a positive `send_result`. */
  sendResultTimeoutMs?: number;
  /** Default 45000 ms; reconnect when no `pong` arrives within this window. */
  pongTimeoutMs?: number;
  /** Default 30000 ms; used as an AbortSignal timeout for HTTP calls. */
  httpTimeoutMs?: number;
  /** Default true. */
  reconnect?: boolean;
  /** Default 30000 ms. */
  maxBackoffMs?: number;
  logger?: Logger;
  onMessage?: (message: Envelope) => void;
  onPresence?: (agents: AgentSummary[]) => void;
  onRoom?: (frame: RoomFrame) => void;
  onAck?: (frame: AckFrame) => void;
  onWelcome?: (frame: WelcomeFrame) => void;
  onError?: (error: HubError) => void;
  onConnectionChange?: (connected: boolean) => void;
}

/** The subset of `HubClient` the plugin and tools depend on. */
export interface HubClientLike {
  readonly ready: boolean;
  readonly agentId: string | null;
  readonly address: string;
  readonly hubUrl: string;
  readonly lastAgents: AgentSummary[];
  connect(): Promise<unknown>;
  close(): void;
  /** Force a reconnect (used to replay messages dropped by inbox overflow). */
  reconnect(): void;
  send(input: SendInput): Promise<SendResultFrame | null>;
  rename(name: string): Promise<RenameResultFrame>;
  lookup(
    name: string,
    options?: {
      machine?: string;
      harness?: string;
      limit?: number;
      since?: number;
      until?: number;
    },
  ): Promise<LookupResultFrame>;
  ack(ids?: string[], rooms?: RoomCursor[]): void;
  room(action: RoomAction, name: string): Promise<RoomFrame>;
  status(status: AgentStatus): void;
  listAgents(): Promise<AgentSummary[]>;
  uploadFile(filePath: string): Promise<FileMeta>;
  downloadFile(fileId: string, outPath: string): Promise<DownloadResult>;
  create(input: CreateInput): Promise<CreateResult>;
  wake(addressOrId: string, prompt?: string): Promise<WakeResult>;
}

export class HubError extends Error {
  readonly code: string;

  constructor(code: string, message: string) {
    super(message);
    this.name = "HubError";
    this.code = code;
  }

  override toString(): string {
    return `${this.code}: ${this.message}`;
  }
}

export function describeError(error: unknown): string {
  if (error instanceof HubError) return `${error.code}: ${error.message}`;
  if (error instanceof Error) return error.message;
  if (typeof error === "string") return error;
  try {
    return JSON.stringify(error);
  } catch {
    return String(error);
  }
}

interface NormalizedHub {
  wsUrl: string;
  httpBase: string;
}

/**
 * Accept `ws://…`, `wss://…`, `http://…`, `https://…`, or bare `host:port`.
 * The control plane always ends at `/ws`; the HTTP base keeps any prefix.
 */
export function normalizeHubUrl(raw: string): NormalizedHub {
  const value = String(raw ?? "").trim();
  if (value.length === 0) throw new Error("hub URL is empty");
  if (
    /^[a-z][a-z0-9+.-]*:\/\//i.test(value) &&
    !/^(?:wss?|https?):\/\//i.test(value)
  ) {
    throw new Error(`invalid hub URL: ${raw}`);
  }

  let wsUrl = value;
  if (/^https?:\/\//i.test(value)) {
    wsUrl = value.replace(/^http/i, "ws");
  } else if (!/^wss?:\/\//i.test(value)) {
    wsUrl = `ws://${value}`;
  }

  let url: URL;
  try {
    url = new URL(wsUrl);
  } catch {
    throw new Error(`invalid hub URL: ${raw}`);
  }
  if (url.protocol !== "ws:" && url.protocol !== "wss:") {
    throw new Error(`invalid hub URL protocol: ${url.protocol}`);
  }

  let pathname = url.pathname.replace(/\/+$/, "");
  if (pathname === "") pathname = "/ws";
  else if (!pathname.endsWith("/ws")) pathname = `${pathname}/ws`;
  url.pathname = pathname;

  const httpProtocol = url.protocol === "wss:" ? "https:" : "http:";
  const prefix = pathname.replace(/\/ws$/, "");
  const httpBase = `${httpProtocol}//${url.host}${prefix}`.replace(/\/+$/, "");

  return { wsUrl: url.toString(), httpBase };
}

interface WebSocketLike {
  readonly readyState: number;
  /** Frames are delivered as ArrayBuffer rather than Blob when supported. */
  binaryType?: string;
  send(data: string | Uint8Array): void;
  close(code?: number, reason?: string): void;
  addEventListener(type: string, listener: (event: any) => void): void;
}

type WebSocketCtor = new (url: string) => WebSocketLike;

interface WelcomeWaiter {
  resolve: (frame: WelcomeFrame) => void;
  reject: (error: Error) => void;
}

interface RoomWaiter {
  /** Internal request id (the wire protocol has no client correlation id). */
  id: string;
  /** Correlation key: expected reply action plus the room name. */
  key: string;
  action: RoomAction;
  name: string;
  resolve: (frame: RoomFrame) => void;
  reject: (error: Error) => void;
  timer: ReturnType<typeof setTimeout> | null;
}

interface ResultWaiter<T> {
  resolve: (frame: T) => void;
  reject: (error: Error) => void;
  timer: ReturnType<typeof setTimeout> | null;
}

const HANDSHAKE_FATAL_CODES = new Set([
  "unauthorized",
  "protocol_mismatch",
  "unsupported_codec",
  "invalid_frame",
  "too_large",
  // Persistent or identity-level rejections: retrying cannot succeed.
  "kicked",
  "token_revoked",
  "address_in_use",
  "session_mismatch",
]);

const FILE_ID_HEX = /^[0-9a-f]{64}$/;
const AGENT_ID_RE =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

function toError(value: unknown): Error {
  if (value instanceof Error) return value;
  return new Error(typeof value === "string" ? value : String(value));
}

function decodeServerFrame(data: unknown, codec: Codec): ServerFrame {
  let decoded: unknown;
  if (typeof data === "string") {
    decoded = JSON.parse(data);
  } else if (codec === "msgpack" && data instanceof Uint8Array) {
    decoded = msgpackDecode(data);
  } else if (codec === "msgpack" && data instanceof ArrayBuffer) {
    decoded = msgpackDecode(new Uint8Array(data));
  } else {
    throw new Error(`unexpected WebSocket frame for the ${codec} codec`);
  }
  if (
    !decoded ||
    typeof decoded !== "object" ||
    typeof (decoded as { t?: unknown }).t !== "string"
  ) {
    throw new Error("frame must be an object with a string 't'");
  }
  return decoded as ServerFrame;
}

function isAsciiHeaderValue(value: string): boolean {
  return value.length > 0 && /^[\x20-\x7e]+$/.test(value);
}

async function httpError(response: Response): Promise<HubError> {
  try {
    const body = (await response.json()) as {
      error?: { code?: string; message?: string };
    };
    const code = body?.error?.code;
    if (typeof code === "string" && code.length > 0) {
      return new HubError(code, body.error?.message ?? `HTTP ${response.status}`);
    }
  } catch {
    // Fall through to the status-based message.
  }
  return new HubError(
    "http_error",
    `HTTP ${response.status} ${response.statusText}`.trim(),
  );
}

export class HubClient implements HubClientLike {
  readonly wsUrl: string;
  readonly httpBase: string;
  private addressValue: string;

  private readonly authSecret: string;
  private readonly protocolValue: 1 | 2;
  private readonly requestedRole?: Role;
  private sessionSecretValue?: string;
  private readonly machine: string;
  private readonly harness: string;
  private name: string;
  private readonly codecPreference: Codec[];
  private readonly rooms: string[];
  private readonly session?: string;
  private codec: Codec = "json";
  private readonly cwd?: string;
  private readonly ip?: string;
  private readonly caps: string[];
  private readonly pingIntervalMs: number;
  private readonly connectTimeoutMs: number;
  private readonly requestTimeoutMs: number;
  private readonly sendResultTimeoutMs: number;
  private readonly pongTimeoutMs: number;
  private readonly httpTimeoutMs: number;
  private readonly reconnectEnabled: boolean;
  private readonly maxBackoffMs: number;
  private readonly log: Logger;

  private readonly onMessage?: (message: Envelope) => void;
  private readonly onPresence?: (agents: AgentSummary[]) => void;
  private readonly onRoom?: (frame: RoomFrame) => void;
  private readonly onAck?: (frame: AckFrame) => void;
  private readonly onWelcome?: (frame: WelcomeFrame) => void;
  private readonly onError?: (error: HubError) => void;
  private readonly onConnectionChange?: (connected: boolean) => void;

  private ws: WebSocketLike | null = null;
  private connecting = false;
  private welcomed = false;
  private manualClose = false;
  private fatal = false;
  private forcedReconnect = false;
  private attempt = 0;
  private lastPongAt = 0;
  private welcomeFrame: WelcomeFrame | null = null;
  private agentIdValue: string | null = null;
  private roleValue: Role | null = null;
  private featuresValue: string[] = [];
  private agents: AgentSummary[] = [];
  private pingTimer: ReturnType<typeof setInterval> | null = null;
  private livenessTimer: ReturnType<typeof setInterval> | null = null;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private welcomeTimer: ReturnType<typeof setTimeout> | null = null;
  private welcomeWaiters: WelcomeWaiter[] = [];
  private readonly roomWaiters = new Map<string, RoomWaiter[]>();
  private readonly sendWaiters = new Map<string, ResultWaiter<SendResultFrame>>();
  private readonly renameWaiters = new Map<string, ResultWaiter<RenameResultFrame>>();
  private readonly lookupWaiters = new Map<string, ResultWaiter<LookupResultFrame>>();

  constructor(options: HubClientOptions) {
    if (!options || typeof options !== "object") {
      throw new Error("HubClient options are required");
    }
    if (!options.hub) throw new Error("CM_HUB / hub URL is required");
    if (!options.token) throw new Error("CM_TOKEN / token is required");
    if (options.protocol !== undefined && options.protocol !== 1 && options.protocol !== 2) {
      throw new Error(`unsupported protocol version: ${String(options.protocol)}`);
    }

    const normalized = normalizeHubUrl(options.hub);
    this.wsUrl = normalized.wsUrl;
    this.httpBase = normalized.httpBase;
    this.protocolValue = options.protocol ?? 2;
    this.authSecret = options.token;
    this.requestedRole = options.requestedRole;
    this.sessionSecretValue = options.sessionSecret;
    this.codecPreference =
      options.codecs ??
      (this.protocolValue === 2 ? ["msgpack", "json"] : ["json"]);
    this.rooms = options.rooms ?? [];
    this.session = options.session;

    this.machine = options.machine;
    this.harness = options.harness;
    this.name = options.name;
    for (const [label, component] of [
      ["machine", this.machine],
      ["harness", this.harness],
      ["name", this.name],
    ] as const) {
      if (!isValidComponent(component)) {
        throw new Error(
          `invalid CrossMessage ${label} component: must be 1-64 characters ` +
            "without '/', '\\', whitespace, or control/format characters",
        );
      }
    }
    this.addressValue = `${this.machine}/${this.harness}/${this.name}`;

    this.cwd = options.cwd;
    this.ip = options.ip;
    this.caps = options.caps ?? ["file"];
    this.pingIntervalMs = options.pingIntervalMs ?? 15_000;
    this.connectTimeoutMs = options.connectTimeoutMs ?? 30_000;
    this.requestTimeoutMs = options.requestTimeoutMs ?? 10_000;
    this.sendResultTimeoutMs = options.sendResultTimeoutMs ?? 5_000;
    this.pongTimeoutMs = options.pongTimeoutMs ?? 45_000;
    this.httpTimeoutMs = options.httpTimeoutMs ?? 30_000;
    this.reconnectEnabled = options.reconnect !== false;
    this.maxBackoffMs = options.maxBackoffMs ?? 30_000;

    this.log = options.logger ?? (() => {});
    this.onMessage = options.onMessage;
    this.onPresence = options.onPresence;
    this.onRoom = options.onRoom;
    this.onAck = options.onAck;
    this.onWelcome = options.onWelcome;
    this.onError = options.onError;
    this.onConnectionChange = options.onConnectionChange;
  }

  get address(): string {
    return this.addressValue;
  }

  get ready(): boolean {
    return this.welcomed && this.ws !== null;
  }

  get agentId(): string | null {
    return this.agentIdValue;
  }

  get hubUrl(): string {
    return this.wsUrl;
  }

  get protocol(): 1 | 2 {
    return this.protocolValue;
  }

  get role(): Role | null {
    return this.roleValue;
  }

  get features(): string[] {
    return [...this.featuresValue];
  }

  get sessionSecret(): string | undefined {
    return this.sessionSecretValue;
  }

  get lastAgents(): AgentSummary[] {
    return [...this.agents];
  }

  /**
   * Open the socket and resolve once the hub's `welcome` arrives. When
   * reconnect is enabled, a failed attempt still schedules background retries;
   * this promise rejects for the current attempt only.
   */
  connect(): Promise<WelcomeFrame> {
    this.manualClose = false;
    this.fatal = false;
    if (this.welcomed && this.welcomeFrame) {
      return Promise.resolve(this.welcomeFrame);
    }
    if (this.ws && this.connecting) {
      return new Promise<WelcomeFrame>((resolve, reject) => {
        this.welcomeWaiters.push({ resolve, reject });
      });
    }
    this.attempt = 0;
    this.clearReconnectTimer();
    return this.openSocket();
  }

  close(): void {
    this.manualClose = true;
    this.forcedReconnect = false;
    this.clearReconnectTimer();
    this.stopPing();
    this.stopLiveness();
    this.clearWelcomeTimer();
    this.failWelcome(new Error("CrossMessage client closed"));
    this.rejectRoomWaiters(new HubError("closed", "CrossMessage client closed"));

    const ws = this.ws;
    const wasWelcomed = this.welcomed;
    this.ws = null;
    this.connecting = false;
    this.welcomed = false;
    if (ws) {
      try {
        ws.close(1000, "client close");
      } catch {
        // The socket may already be closing.
      }
    }
    if (wasWelcomed) this.emit(this.onConnectionChange, false);
  }

  /**
   * Force a fresh handshake. Used when the adapter dropped buffered messages
   * and needs the hub to replay them from the last acknowledged cursor. Even a
   * client created with `reconnect: false` retries until this attempt succeeds;
   * the normal reconnect policy applies afterwards.
   */
  reconnect(): void {
    this.manualClose = false;
    this.fatal = false;
    this.forcedReconnect = true;

    const ws = this.ws;
    const wasWelcomed = this.welcomed;
    this.ws = null;
    this.connecting = false;
    this.welcomed = false;
    this.stopPing();
    this.stopLiveness();
    this.clearWelcomeTimer();
    this.failWelcome(new Error("CrossMessage reconnect requested"));
    this.rejectRoomWaiters(
      new HubError("reconnecting", "CrossMessage reconnect requested"),
    );
    if (ws) {
      try {
        ws.close(1000, "reconnect");
      } catch {
        // Ignore.
      }
    }
    if (wasWelcomed) this.emit(this.onConnectionChange, false);

    this.clearReconnectTimer();
    this.scheduleReconnect();
  }

  async send(input: SendInput): Promise<SendResultFrame | null> {
    if (!input || typeof input !== "object" || !input.to) {
      throw new Error("send requires a target");
    }
    if (!input.body || typeof input.body !== "object") {
      throw new Error("send requires a body");
    }
    if (input.kind === "file") {
      if (!isFileBody(input.body)) throw new Error("file messages require a file body");
    } else if (!("text" in input.body)) {
      throw new Error(`${input.kind} messages require a text body`);
    }

    const msg: Record<string, unknown> = {
      to: input.to,
      kind: input.kind,
      body: input.body,
    };
    if (input.thread_id !== undefined) msg.thread_id = input.thread_id;
    if (input.reply_to !== undefined) msg.reply_to = input.reply_to;
    if (input.expires_at !== undefined) msg.expires_at = input.expires_at;
    if (input.ack_required !== undefined) msg.ack_required = input.ack_required;

    if (this.protocolValue === 1) {
      // v1 has no positive send confirmation.
      this.sendFrame({ t: "send", msg });
      return null;
    }
    const requestId = randomUUID();
    const result = await this.waitForResult(
      this.sendWaiters,
      requestId,
      (timer) => {
        this.sendFrame({ t: "send", request_id: requestId, msg });
        return timer;
      },
      this.sendResultTimeoutMs,
    );
    if (result.status === "rejected") {
      throw new HubError(
        result.code ?? "rejected",
        result.message ?? "send rejected",
      );
    }
    return result;
  }

  async rename(name: string): Promise<RenameResultFrame> {
    if (this.protocolValue !== 2) {
      throw new HubError("not_supported", "rename requires protocol 2");
    }
    if (!isValidComponent(name)) {
      throw new HubError("invalid_frame", `invalid agent name: ${name}`);
    }
    const requestId = randomUUID();
    const result = await this.waitForResult(this.renameWaiters, requestId, (timer) => {
      this.sendFrame({ t: "rename", request_id: requestId, name });
      return timer;
    });
    if (result.status !== "renamed") {
      throw new HubError(
        result.code ?? "rejected",
        result.message ?? "rename rejected",
      );
    }
    const parts = result.address.split("/");
    if (parts.length === 3 && isValidComponent(parts[2])) {
      this.name = parts[2];
      this.addressValue = result.address;
    }
    return result;
  }

  async lookup(
    name: string,
    options: {
      machine?: string;
      harness?: string;
      limit?: number;
      since?: number;
      until?: number;
    } = {},
  ): Promise<LookupResultFrame> {
    if (this.protocolValue !== 2) {
      throw new HubError("not_supported", "lookup requires protocol 2");
    }
    const requestId = randomUUID();
    const frame: Record<string, unknown> = {
      t: "lookup",
      request_id: requestId,
      name,
    };
    if (options.machine) frame.machine = options.machine;
    if (options.harness) frame.harness = options.harness;
    if (options.limit !== undefined) frame.limit = options.limit;
    if (options.since !== undefined) frame.since = options.since;
    if (options.until !== undefined) frame.until = options.until;
    return await this.waitForResult(this.lookupWaiters, requestId, (timer) => {
      this.sendFrame(frame);
      return timer;
    });
  }

  private requireLeader(action: string): void {
    if (this.protocolValue !== 2) {
      throw new HubError(
        "not_leader",
        `${action} requires protocol 2 and a leader role`,
      );
    }
    if (this.roleValue !== "leader") {
      throw new HubError(
        "not_leader",
        `role ${this.roleValue ?? "unknown"} cannot ${action}`,
      );
    }
  }

  /** Resolve `id:<uuid>`, a bare UUID, a full address, or a short name. */
  async resolveAgentId(addressOrId: string): Promise<string> {
    const raw = String(addressOrId ?? "").trim();
    const value = /^name:/i.test(raw) ? raw.slice("name:".length).trim() : raw;
    if (value.length === 0) {
      throw new HubError("invalid_target", "wake target is empty");
    }
    const lower = value.toLowerCase();
    if (lower.startsWith("id:")) {
      const id = value.slice(3).trim();
      if (!AGENT_ID_RE.test(id)) {
        throw new HubError("invalid_target", `invalid agent id: ${id}`);
      }
      return id.toLowerCase();
    }
    if (AGENT_ID_RE.test(value)) return lower;

    if (value.includes("/")) {
      const parsed = parseAgentAddress(value);
      if (!parsed) {
        throw new HubError(
          "invalid_target",
          `wake target must be a full machine/harness/name address: ${value}`,
        );
      }
      return this.resolveLookup(parsed.name, parsed.machine, parsed.harness);
    }
    return this.resolveLookup(value);
  }

  private async resolveLookup(
    name: string,
    machine?: string,
    harness?: string,
  ): Promise<string> {
    const result = await this.lookup(name, { machine, harness, limit: 100 });
    const matches = Array.isArray(result.matches) ? result.matches : [];
    if (matches.length === 0) {
      throw new HubError("unknown_agent", `no registered agent matches ${name}`);
    }
    if (matches.length > 1) {
      const candidates = matches
        .map((match) => `${match.id} (${match.address})`)
        .join(", ");
      throw new HubError(
        "ambiguous_host",
        `wake target ${name} matches ${matches.length} agents: ${candidates}`,
      );
    }
    return matches[0]!.id;
  }

  async create(input: CreateInput): Promise<CreateResult> {
    this.requireLeader("create a session");
    if (!input || typeof input !== "object") {
      throw new HubError("invalid_argument", "create requires an input object");
    }
    if (!isValidComponent(input.machine)) {
      throw new HubError("invalid_argument", "invalid machine component");
    }
    if (!isValidComponent(input.harness)) {
      throw new HubError("invalid_argument", "invalid harness component");
    }
    if (typeof input.cwd !== "string" || input.cwd.trim().length === 0) {
      throw new HubError("invalid_argument", "cwd must be a non-empty path");
    }
    if (typeof input.prompt !== "string" || input.prompt.trim().length === 0) {
      throw new HubError("invalid_argument", "prompt must be non-empty");
    }
    const rooms = (input.rooms ?? []).map((room) => {
      if (!isValidRoomName(room)) {
        throw new HubError("invalid_argument", `invalid room name: ${room}`);
      }
      return room;
    });
    const payload: Record<string, unknown> = {
      machine: input.machine,
      harness: input.harness,
      cwd: input.cwd,
      prompt: input.prompt,
      params: input.params ?? {},
    };
    if (rooms.length > 0) payload.rooms = rooms;
    if (input.name !== undefined) {
      if (!isValidComponent(input.name)) {
        throw new HubError("invalid_argument", "invalid name component");
      }
      payload.name = input.name;
    }
    if (typeof input.model === "string" && input.model.trim().length > 0) {
      payload.model = input.model.trim();
    }
    return this.postJson<CreateResult>("/api/create", payload);
  }

  async wake(addressOrId: string, prompt?: string): Promise<WakeResult> {
    this.requireLeader("wake an agent");
    const id = await this.resolveAgentId(addressOrId);
    const body: Record<string, unknown> = {};
    if (typeof prompt === "string" && prompt.trim().length > 0) {
      body.prompt = prompt.trim();
    }
    return this.postJson<WakeResult>(
      `/api/agents/${encodeURIComponent(id)}/wake`,
      body,
    );
  }

  private async postJson<T extends object>(
    path: string,
    payload: Record<string, unknown>,
  ): Promise<T> {
    const response = await fetch(`${this.httpBase}${path}`, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${this.authSecret}`,
        "Content-Type": "application/json",
        Accept: "application/json",
      },
      body: JSON.stringify(payload),
      signal: AbortSignal.timeout(this.httpTimeoutMs),
    });
    if (!response.ok) throw await httpError(response);
    const text = await response.text();
    if (text.trim().length === 0) return {} as T;
    try {
      const parsed: unknown = JSON.parse(text);
      return (
        parsed && typeof parsed === "object" ? parsed : { result: parsed }
      ) as T;
    } catch {
      throw new HubError("internal", "hub returned invalid JSON");
    }
  }

  private waitForResult<T>(
    waiters: Map<string, ResultWaiter<T>>,
    requestId: string,
    send: (timer: ReturnType<typeof setTimeout> | null) => void,
    timeoutMs: number = this.requestTimeoutMs,
  ): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      const waiter: ResultWaiter<T> = { resolve, reject, timer: null };
      waiter.timer = setTimeout(() => {
        waiters.delete(requestId);
        // A send timeout is `unknown`, never `sent`: the Hub may or may not
        // have persisted the envelope.
        reject(new HubError("unknown", "timed out waiting for a hub result"));
      }, timeoutMs);
      waiter.timer.unref?.();
      waiters.set(requestId, waiter);
      try {
        send(waiter.timer);
      } catch (error) {
        waiters.delete(requestId);
        if (waiter.timer) clearTimeout(waiter.timer);
        reject(toError(error));
      }
    });
  }

  ack(ids: string[] = [], rooms: RoomCursor[] = []): void {
    this.sendFrame({ t: "ack", ids, rooms });
  }

  room(action: RoomAction, name: string): Promise<RoomFrame> {
    if (action !== "join" && action !== "leave" && action !== "list") {
      return Promise.reject(new Error(`unsupported room action: ${String(action)}`));
    }
    if (!isValidRoomName(name)) {
      return Promise.reject(new Error(`invalid room name: ${String(name)}`));
    }
    if (!this.ready) {
      return Promise.reject(new Error("not connected to the CrossMessage hub"));
    }

    // The v1 `room` reply carries no client correlation id. Join/leave/list
    // have distinct reply actions, so (reply action, name) is the strongest
    // available key; same-action requests for one room remain FIFO.
    const replyAction =
      action === "join" ? "joined" : action === "leave" ? "left" : "list";
    const key = `${replyAction}:${name}`;

    return new Promise<RoomFrame>((resolve, reject) => {
      const waiter: RoomWaiter = {
        id: randomUUID(),
        key,
        action,
        name,
        resolve,
        reject,
        timer: null,
      };

      waiter.timer = setTimeout(() => {
        this.removeRoomWaiter(waiter);
        reject(
          new Error(
            `timed out waiting for hub response to room ${action} "${name}"`,
          ),
        );
      }, this.requestTimeoutMs);
      waiter.timer.unref?.();

      const queue = this.roomWaiters.get(key);
      if (queue) queue.push(waiter);
      else this.roomWaiters.set(key, [waiter]);

      try {
        this.sendFrame({ t: "room", action, name });
      } catch (error) {
        this.removeRoomWaiter(waiter);
        reject(toError(error));
      }
    });
  }

  status(status: AgentStatus): void {
    if (status !== "idle" && status !== "busy") {
      throw new Error(`invalid status: ${String(status)}`);
    }
    this.sendFrame({ t: "status", status });
  }

  async listAgents(): Promise<AgentSummary[]> {
    const response = await fetch(`${this.httpBase}/api/agents`, {
      headers: { Authorization: `Bearer ${this.authSecret}` },
      signal: AbortSignal.timeout(this.httpTimeoutMs),
    });
    if (!response.ok) throw await httpError(response);
    const body = (await response.json()) as { agents?: AgentSummary[] };
    const agents = Array.isArray(body?.agents) ? body.agents : [];
    this.agents = agents;
    return agents;
  }

  async uploadFile(filePath: string): Promise<FileMeta> {
    if (typeof filePath !== "string" || filePath.length === 0) {
      throw new Error("uploadFile requires a path");
    }
    const bytes = await readFile(filePath);
    const fileName = basename(filePath) || "upload.bin";

    const url = new URL(`${this.httpBase}/files`);
    const headers: Record<string, string> = {
      Authorization: `Bearer ${this.authSecret}`,
    };
    if (isAsciiHeaderValue(fileName)) {
      headers["x-filename"] = fileName;
    } else {
      // Header values must be ASCII; use the query-parameter form instead.
      url.searchParams.set("name", fileName);
    }

    const response = await fetch(url.toString(), {
      method: "POST",
      headers,
      body: new Uint8Array(bytes),
      signal: AbortSignal.timeout(this.httpTimeoutMs),
    });
    if (!response.ok) throw await httpError(response);

    const meta = (await response.json()) as FileMeta;
    if (
      !meta ||
      typeof meta.file_id !== "string" ||
      !FILE_ID_HEX.test(meta.file_id) ||
      typeof meta.sha256 !== "string" ||
      meta.sha256 !== meta.file_id ||
      typeof meta.name !== "string" ||
      meta.name.length === 0 ||
      meta.name.length > 200 ||
      typeof meta.size !== "number" ||
      !Number.isInteger(meta.size) ||
      meta.size < 0
    ) {
      throw new Error("hub returned an invalid file metadata response");
    }
    return meta;
  }

  async downloadFile(fileId: string, outPath: string): Promise<DownloadResult> {
    if (typeof fileId !== "string" || !FILE_ID_HEX.test(fileId)) {
      throw new Error("file_id must be 64 lowercase hex characters (sha256)");
    }
    if (typeof outPath !== "string" || outPath.length === 0) {
      throw new Error("downloadFile requires an output path");
    }

    const response = await fetch(`${this.httpBase}/files/${fileId}`, {
      headers: { Authorization: `Bearer ${this.authSecret}` },
      signal: AbortSignal.timeout(this.httpTimeoutMs),
    });
    if (!response.ok) throw await httpError(response);

    const bytes = Buffer.from(await response.arrayBuffer());
    const sha256 = createHash("sha256").update(bytes).digest("hex");
    if (sha256 !== fileId) {
      throw new Error(
        `sha256 mismatch: hub returned ${sha256}, expected ${fileId}`,
      );
    }
    const headerSha = response.headers.get("x-content-sha256");
    if (headerSha !== null && headerSha !== sha256) {
      throw new Error(
        `sha256 mismatch: X-Content-Sha256 is ${headerSha}, computed ${sha256}`,
      );
    }
    const contentLength = response.headers.get("content-length");
    if (contentLength !== null) {
      const announced = Number(contentLength);
      if (!Number.isInteger(announced) || announced !== bytes.length) {
        throw new Error(
          `content length mismatch: hub announced ${contentLength} bytes, ` +
            `received ${bytes.length}`,
        );
      }
    }

    await mkdir(dirname(outPath), { recursive: true });
    const tempPath = `${outPath}.${randomUUID()}.part`;
    try {
      await writeFile(tempPath, bytes);
      await rename(tempPath, outPath);
    } catch (error) {
      try {
        await unlink(tempPath);
      } catch {
        // Best effort cleanup.
      }
      throw toError(error);
    }

    return { path: outPath, size: bytes.length, sha256 };
  }

  // -------------------------------------------------------------------------
  // Internals
  // -------------------------------------------------------------------------

  private openSocket(): Promise<WelcomeFrame> {
    const Ctor = (globalThis as { WebSocket?: WebSocketCtor }).WebSocket;
    if (!Ctor) {
      return Promise.reject(
        new Error("global WebSocket is unavailable; Node >= 22 is required"),
      );
    }

    if (this.ws) this.discardSocket();

    const promise = new Promise<WelcomeFrame>((resolve, reject) => {
      this.welcomeWaiters.push({ resolve, reject });
    });

    let ws: WebSocketLike;
    try {
      ws = new Ctor(this.wsUrl);
    } catch (error) {
      this.failWelcome(toError(error));
      return promise;
    }
    // Node/undici defaults binary frames to Blob; the msgpack decoder needs
    // an ArrayBuffer (protocol v2 §11).
    if (ws.binaryType !== "arraybuffer") {
      try {
        ws.binaryType = "arraybuffer";
      } catch {
        // A host without binaryType support falls back to its default; the
        // decoder rejects Blob frames with a clear error.
      }
    }

    this.ws = ws;
    this.connecting = true;

    ws.addEventListener("open", () => this.handleOpen(ws));
    ws.addEventListener("message", (event) => this.handleMessage(ws, event));
    ws.addEventListener("close", (event) => this.handleClose(ws, event));
    ws.addEventListener("error", (event) => this.handleSocketError(ws, event));

    this.clearWelcomeTimer();
    this.welcomeTimer = setTimeout(() => {
      this.failWelcome(
        new Error(`timed out waiting for welcome from ${this.wsUrl}`),
      );
      try {
        ws.close(1000, "welcome timeout");
      } catch {
        // Ignore.
      }
    }, this.connectTimeoutMs);
    this.welcomeTimer.unref?.();

    return promise;
  }

  private discardSocket(): void {
    const ws = this.ws;
    this.ws = null;
    this.welcomed = false;
    this.connecting = false;
    this.stopPing();
    this.stopLiveness();
    if (ws) {
      try {
        ws.close(1000, "replaced");
      } catch {
        // Ignore.
      }
    }
  }

  private handleOpen(ws: WebSocketLike): void {
    if (this.ws !== ws) return;

    const agent: HelloAgent = {
      machine: this.machine,
      harness: this.harness,
      name: this.name,
      port: 0,
      caps: this.caps,
    };
    if (typeof this.cwd === "string" && this.cwd.length > 0) agent.cwd = this.cwd;
    if (typeof this.ip === "string" && this.ip.length > 0) agent.ip = this.ip;

    let hello: HelloFrame;
    if (this.protocolValue === 2) {
      if (this.agentIdValue) agent.id = this.agentIdValue;
      if (this.rooms.length > 0) agent.rooms = [...this.rooms];
      if (this.session) agent.session = this.session;
      if (this.sessionSecretValue) agent.session_secret = this.sessionSecretValue;
      hello = {
        t: "hello",
        protocol: 2,
        token: this.authSecret,
        codecs: this.codecPreference,
        agent,
      };
      if (this.requestedRole) hello.requested_role = this.requestedRole;
    } else {
      hello = {
        t: "hello",
        protocol: 1,
        token: this.authSecret,
        codecs: ["json"],
        agent,
      };
    }

    try {
      ws.send(JSON.stringify(hello));
    } catch (error) {
      this.log("error", `failed to send hello: ${describeError(error)}`);
      this.failWelcome(toError(error));
      try {
        ws.close(1008, "hello failed");
      } catch {
        // Ignore.
      }
    }
  }

  private handleMessage(ws: WebSocketLike, event: { data?: unknown }): void {
    if (this.ws !== ws) return;

    const data = event?.data;
    let frame: ServerFrame;
    try {
      frame = decodeServerFrame(data, this.codec);
    } catch {
      this.log("warn", `ignoring undecodable ${this.codec} frame from hub`);
      return;
    }
    if (!frame || typeof frame !== "object" || typeof (frame as { t?: unknown }).t !== "string") {
      this.log("warn", "ignoring frame without a string tag from hub");
      return;
    }

    switch (frame.t) {
      case "welcome":
        this.handleWelcome(frame);
        return;
      case "msg":
        if (frame.msg && typeof frame.msg === "object") {
          this.emit(this.onMessage, frame.msg);
        }
        return;
      case "ack":
        this.emit(this.onAck, frame);
        return;
      case "presence":
        this.agents = Array.isArray(frame.agents) ? frame.agents : [];
        this.emit(this.onPresence, this.agents);
        return;
      case "room":
        this.resolveRoom(frame);
        return;
      case "pong":
        this.lastPongAt = Date.now();
        return;
      case "send_result":
        this.resolveResult(this.sendWaiters, frame.request_id, frame);
        return;
      case "rename_result":
        this.resolveResult(this.renameWaiters, frame.request_id, frame);
        return;
      case "lookup_result":
        this.resolveResult(this.lookupWaiters, frame.request_id, frame);
        return;
      case "error":
        this.handleHubError(frame.code, frame.message);
        return;
      default:
        this.log("warn", `ignoring unknown frame type: ${String((frame as { t?: unknown }).t)}`);
    }
  }

  private handleWelcome(frame: WelcomeFrame): void {
    const expectedProtocol = this.protocolValue;
    if (frame.protocol !== expectedProtocol) {
      const error = new HubError(
        "protocol_mismatch",
        `hub welcome protocol ${String(frame.protocol)} is not ${expectedProtocol}`,
      );
      this.failWelcome(error);
      this.emit(this.onError, error);
      return;
    }
    if (
      frame.codec !== "json" &&
      !(this.protocolValue === 2 && frame.codec === "msgpack")
    ) {
      const error = new HubError(
        "unsupported_codec",
        `hub negotiated unsupported codec ${String(frame.codec)}`,
      );
      this.failWelcome(error);
      this.emit(this.onError, error);
      return;
    }
    this.codec = frame.codec === "msgpack" ? "msgpack" : "json";
    this.welcomed = true;
    this.connecting = false;
    this.attempt = 0;
    this.forcedReconnect = false;
    this.lastPongAt = Date.now();
    this.agentIdValue =
      typeof frame.agent_id === "string" ? frame.agent_id : this.agentIdValue;
    this.roleValue = this.effectiveRole(frame);
    this.featuresValue = Array.isArray(frame.features)
      ? frame.features.filter((feature): feature is string => typeof feature === "string")
      : [];
    if (typeof frame.session_secret === "string" && frame.session_secret.length > 0) {
      this.sessionSecretValue = frame.session_secret;
    }
    this.agents = Array.isArray(frame.agents) ? frame.agents : [];
    this.welcomeFrame = frame;
    this.clearWelcomeTimer();

    const waiters = this.welcomeWaiters;
    this.welcomeWaiters = [];
    for (const waiter of waiters) waiter.resolve(frame);

    this.startPing();
    this.startLiveness();
    this.log("info", "connected to CrossMessage hub", {
      address: this.address,
      agent_id: this.agentIdValue,
      protocol: this.protocolValue,
      role: this.roleValue,
      pending: frame.pending,
    });
    this.emit(this.onConnectionChange, true);
    this.emit(this.onWelcome, frame);
  }

  /**
   * The effective role is the lower of the Hub's role and this session's own
   * request.  A welcome without `role` (an older hub) grants leadership only
   * on v1; a protocol 2 connection defaults to `member`.
   */
  private effectiveRole(frame: WelcomeFrame): Role {
    if (this.requestedRole === "member") return "member";
    if (frame.role === "member" || frame.role === "leader") return frame.role;
    return frame.protocol === 1 ? "leader" : "member";
  }

  private handleHubError(code: string, message: string): void {
    const error = new HubError(
      typeof code === "string" && code.length > 0 ? code : "unknown_error",
      typeof message === "string" ? message : "",
    );

    if (!this.welcomed) {
      this.fatal = HANDSHAKE_FATAL_CODES.has(error.code);
      this.log("error", `hub rejected the connection: ${error.toString()}`);
      this.failWelcome(error);
      this.emit(this.onError, error);
      const ws = this.ws;
      if (ws) {
        try {
          ws.close(1008, "handshake failed");
        } catch {
          // Ignore.
        }
      }
      return;
    }

    this.log("warn", `hub error: ${error.toString()}`);
    this.emit(this.onError, error);
    if (
      error.code === "not_joined" ||
      error.code === "invalid_frame" ||
      error.code === "internal"
    ) {
      // Error frames carry no request id; reject the in-flight room requests
      // instead of letting them time out.
      this.rejectRoomWaiters(error);
    }
  }

  private handleSocketError(ws: WebSocketLike, event: unknown): void {
    if (this.ws !== ws) return;
    const detail =
      event && typeof event === "object" && "message" in event
        ? String((event as { message?: unknown }).message)
        : "WebSocket error";
    this.log("warn", `WebSocket error for ${this.wsUrl}: ${detail}`);
  }

  private handleClose(
    ws: WebSocketLike,
    event: { code?: number; reason?: string },
  ): void {
    if (this.ws !== ws) return;

    const wasWelcomed = this.welcomed;
    this.ws = null;
    this.connecting = false;
    this.welcomed = false;
    this.stopPing();
    this.stopLiveness();
    this.clearWelcomeTimer();

    if (this.welcomeWaiters.length > 0) {
      const code = event && typeof event.code === "number" ? event.code : "?";
      this.failWelcome(
        new Error(`hub connection closed before welcome (code ${code})`),
      );
    }
    this.rejectRoomWaiters(
      new HubError("disconnected", "hub connection closed"),
    );

    if (wasWelcomed) {
      this.emit(this.onConnectionChange, false);
    }
    if (!this.manualClose) {
      this.log(
        wasWelcomed ? "warn" : "info",
        `CrossMessage hub connection closed (code ${
          event && typeof event.code === "number" ? event.code : "?"
        })`,
      );
    }
    this.scheduleReconnect();
  }

  private scheduleReconnect(): void {
    if (this.manualClose || this.fatal) return;
    if (!this.reconnectEnabled && !this.forcedReconnect) return;
    if (this.reconnectTimer) return;

    this.attempt += 1;
    const exponent = Math.min(this.attempt - 1, 5);
    const base = Math.min(this.maxBackoffMs, 1_000 * 2 ** exponent);
    // Additive jitter keeps herds of agents from reconnecting in lockstep.
    const jitter = Math.floor(base * 0.2 * Math.random());
    const delay = Math.min(this.maxBackoffMs, base + jitter);
    this.log("info", `reconnecting to CrossMessage hub in ${delay} ms`, {
      attempt: this.attempt,
    });

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      if (this.manualClose || this.fatal) return;
      this.openSocket().catch((error: unknown) => {
        this.log("warn", `CrossMessage reconnect failed: ${describeError(error)}`);
        if (!this.ws) this.scheduleReconnect();
      });
    }, delay);
    this.reconnectTimer.unref?.();
  }

  private startPing(): void {
    this.stopPing();
    this.pingTimer = setInterval(() => {
      if (!this.welcomed) return;
      try {
        this.sendFrame({ t: "ping", ts: Date.now() });
      } catch (error) {
        this.log("debug", `ping failed: ${describeError(error)}`);
      }
    }, this.pingIntervalMs);
    this.pingTimer.unref?.();
  }

  private stopPing(): void {
    if (this.pingTimer) {
      clearInterval(this.pingTimer);
      this.pingTimer = null;
    }
  }

  /**
   * Watchdog: the hub answers every `ping` with `pong`. A silent connection
   * (for example a half-open TCP socket) is closed and re-established rather
   * than left hanging until a write finally fails.
   */
  private startLiveness(): void {
    this.stopLiveness();
    const interval = Math.max(
      1_000,
      Math.min(5_000, Math.floor(this.pongTimeoutMs / 3)),
    );
    this.livenessTimer = setInterval(() => {
      if (!this.welcomed) return;
      if (Date.now() - this.lastPongAt < this.pongTimeoutMs) return;
      this.log(
        "warn",
        `no pong from CrossMessage hub for ${this.pongTimeoutMs} ms; reconnecting`,
      );
      this.reconnect();
    }, interval);
    this.livenessTimer.unref?.();
  }

  private stopLiveness(): void {
    if (this.livenessTimer) {
      clearInterval(this.livenessTimer);
      this.livenessTimer = null;
    }
  }

  private clearReconnectTimer(): void {
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }

  private clearWelcomeTimer(): void {
    if (this.welcomeTimer) {
      clearTimeout(this.welcomeTimer);
      this.welcomeTimer = null;
    }
  }

  private failWelcome(error: Error): void {
    this.clearWelcomeTimer();
    const waiters = this.welcomeWaiters;
    this.welcomeWaiters = [];
    for (const waiter of waiters) waiter.reject(error);
    this.failResultWaiters(error);
  }

  private sendFrame(frame: Record<string, unknown>): void {
    if (!this.ready) {
      throw new Error("not connected to the CrossMessage hub");
    }
    if (this.codec === "msgpack") {
      this.ws!.send(msgpackEncode(frame));
    } else {
      this.ws!.send(JSON.stringify(frame));
    }
  }

  private resolveResult<T>(
    waiters: Map<string, ResultWaiter<T>>,
    requestId: string | undefined,
    frame: T,
  ): void {
    if (typeof requestId !== "string") return;
    const waiter = waiters.get(requestId);
    if (!waiter) return;
    waiters.delete(requestId);
    if (waiter.timer) clearTimeout(waiter.timer);
    waiter.timer = null;
    waiter.resolve(frame);
  }

  private failResultWaiters(error: Error): void {
    for (const waiters of [
      this.sendWaiters,
      this.renameWaiters,
      this.lookupWaiters,
    ] as Array<Map<string, ResultWaiter<unknown>>>) {
      for (const waiter of waiters.values()) {
        if (waiter.timer) clearTimeout(waiter.timer);
        waiter.reject(error);
      }
      waiters.clear();
    }
  }

  private resolveRoom(frame: RoomFrame): void {
    // Correlate by the expected reply action and the room name. Requests with
    // the same key are resolved in send order.
    const key = `${frame.action}:${frame.name}`;
    const queue = this.roomWaiters.get(key);
    const waiter = queue?.shift();
    if (!waiter) {
      this.emit(this.onRoom, frame);
      return;
    }
    if (queue && queue.length === 0) this.roomWaiters.delete(key);
    if (waiter.timer) clearTimeout(waiter.timer);
    waiter.timer = null;
    waiter.resolve(frame);
    this.emit(this.onRoom, frame);
  }

  private removeRoomWaiter(waiter: RoomWaiter): void {
    const queue = this.roomWaiters.get(waiter.key);
    if (queue) {
      const index = queue.indexOf(waiter);
      if (index >= 0) queue.splice(index, 1);
      if (queue.length === 0) this.roomWaiters.delete(waiter.key);
    }
    if (waiter.timer) {
      clearTimeout(waiter.timer);
      waiter.timer = null;
    }
  }

  private rejectRoomWaiters(error: Error): void {
    const all = [...this.roomWaiters.values()].flat();
    this.roomWaiters.clear();
    for (const waiter of all) {
      if (waiter.timer) {
        clearTimeout(waiter.timer);
        waiter.timer = null;
      }
      waiter.reject(error);
    }
  }

  private emit<T>(callback: ((value: T) => void) | undefined, value: T): void {
    if (!callback) return;
    try {
      callback(value);
    } catch (error) {
      this.log("error", `CrossMessage callback failed: ${describeError(error)}`);
    }
  }
}
