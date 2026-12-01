/**
 * DSH (DeepSeek Harness) session event telemetry mapper & Hub uploader.
 *
 * Subscribes to Cordis `session/event` and `agent/error` events (matching
 * `dsh-context` and `@deepseek-ai/dsh-session-telemetry`) to report usage,
 * tool calls/results, AskUserQuestion prompts, background jobs, conversation
 * turns, and live busy/idle status to the CrossMessage Hub.
 */

import { createHash } from "node:crypto";
import type { DshSessionEvent } from "./types.js";

const MAX_FIELD_CHARS = 14_000;
const ASK_USER_TOOL = "ask_user_question";

export interface TelemetryEventPayload {
  event_id?: string;
  kind: string;
  source: "dsh";
  ts: number;
  data: Record<string, unknown>;
}

export interface TelemetryIdentity {
  agentId?: string | null;
  address?: string | null;
}

export type TelemetryTransport = (
  hub: string,
  token: string,
  events: TelemetryEventPayload[],
  identity?: TelemetryIdentity,
) => void;

/** Convert ws:// / wss:// / http:// / https:// Hub URL into an HTTP base URL. */
export function hubHttpUrl(hub: string): string {
  let url = (hub || "").trim().replace(/\/+$/, "");
  if (!url) return "";
  if (url.startsWith("ws://")) url = "http://" + url.slice(5);
  else if (url.startsWith("wss://")) url = "https://" + url.slice(6);
  else if (!url.startsWith("http://") && !url.startsWith("https://")) {
    url = "http://" + url;
  }
  if (url.endsWith("/ws")) url = url.slice(0, -3);
  return url.replace(/\/+$/, "");
}

/** Deterministic UUID-shaped id derived from SHA-256 for Hub-side deduplication. */
export function deterministicEventId(seed: string): string {
  const hex = createHash("sha256").update(seed).digest("hex");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-5${hex.slice(13, 16)}-8${hex.slice(17, 20)}-${hex.slice(20, 32)}`;
}

function clip(text: string, limit = MAX_FIELD_CHARS): string {
  if (text.length <= limit) return text;
  return text.slice(0, limit) + " [truncated]";
}

function asObj(val: unknown): Record<string, unknown> | null {
  return val !== null && typeof val === "object" && !Array.isArray(val)
    ? (val as Record<string, unknown>)
    : null;
}

function asFiniteInt(val: unknown): number | null {
  if (typeof val === "number") {
    return Number.isFinite(val) ? Math.max(0, Math.round(val)) : null;
  }
  if (typeof val === "string" && val.trim() !== "") {
    const n = Number(val);
    return Number.isFinite(n) ? Math.max(0, Math.round(n)) : null;
  }
  return null;
}

function extractTextFromContent(content: unknown): string {
  if (typeof content === "string") return content;
  if (!Array.isArray(content)) return "";
  const parts: string[] = [];
  for (const item of content) {
    if (typeof item === "string") {
      if (item) parts.push(item);
      continue;
    }
    const blk = asObj(item);
    if (!blk) continue;
    if (blk.type === "text" && typeof blk.text === "string" && blk.text) {
      parts.push(blk.text);
    }
  }
  return parts.join("\n").trim();
}

function hasToolCalls(content: unknown): boolean {
  if (!Array.isArray(content)) return false;
  for (const item of content) {
    const blk = asObj(item);
    if (blk && (blk.type === "tool-call" || blk.type === "tool_use")) {
      return true;
    }
  }
  return false;
}

function isInjectedSource(source: unknown): boolean {
  const s = asObj(source);
  if (!s) return false;
  if (typeof s.form === "string" && s.form !== "") return true;
  return typeof s.kind === "string" && s.kind !== "" && s.kind !== "user";
}

function extractCallIdFromToolResult(data: Record<string, unknown>): string | null {
  if (typeof data.callId === "string" && data.callId) return data.callId;
  if (typeof data.toolCallId === "string" && data.toolCallId) return data.toolCallId;
  const msg = asObj(data.message);
  if (msg) {
    if (typeof msg.toolCallId === "string" && msg.toolCallId) return msg.toolCallId;
    if (typeof msg.callId === "string" && msg.callId) return msg.callId;
    const src = asObj(msg.source);
    if (src && typeof src.callId === "string" && src.callId) return src.callId;
  }
  const src = asObj(data.source);
  if (src && typeof src.callId === "string" && src.callId) return src.callId;
  return null;
}

function parseArgsObject(raw: unknown): Record<string, unknown> | null {
  if (typeof raw === "string") {
    try {
      return asObj(JSON.parse(raw));
    } catch {
      return null;
    }
  }
  return asObj(raw);
}

function stringifyArgs(raw: unknown): string | null {
  if (raw == null) return null;
  if (typeof raw === "string") return clip(raw);
  try {
    return clip(JSON.stringify(raw));
  } catch {
    return clip(String(raw));
  }
}

interface SessionTelemetryState {
  model?: string;
  provider?: string;
  contextWindow?: number;
  currentTurn: number;
  inTurn: boolean;
  turnStartedAt: number | null;
  turnCompletedEmitted: boolean;
  lastReplyParts: string[];
  toolStarts: Map<string, { name: string; start: number }>;
  questionCallIds: Set<string>;
  jobs: Map<string, { start: number; detail?: string }>;
  lastSeq: number;
}

export interface TrackerOutput {
  events: TelemetryEventPayload[];
  desiredStatus?: "busy" | "idle";
}

/** Per-session stateful DSH event translator. */
export class DshTelemetryTracker {
  private readonly sessions = new Map<string, SessionTelemetryState>();

  private stateFor(sessionId: string): SessionTelemetryState {
    let st = this.sessions.get(sessionId);
    if (!st) {
      st = {
        currentTurn: 0,
        inTurn: false,
        turnStartedAt: null,
        turnCompletedEmitted: false,
        lastReplyParts: [],
        toolStarts: new Map(),
        questionCallIds: new Set(),
        jobs: new Map(),
        lastSeq: -1,
      };
      this.sessions.set(sessionId, st);
    }
    return st;
  }

  delete(sessionId: string): void {
    this.sessions.delete(sessionId);
  }

  onSessionEvent(sessionId: string, event: DshSessionEvent): TrackerOutput {
    const st = this.stateFor(sessionId);
    const seq = typeof event.seq === "number" && Number.isFinite(event.seq) ? event.seq : -1;
    if (seq >= 0 && seq <= st.lastSeq) {
      return { events: [] };
    }
    if (seq >= 0) st.lastSeq = seq;

    const ts = typeof event.time === "number" && Number.isFinite(event.time) ? event.time : Date.now();
    const data = asObj(event.data) ?? {};
    const events: TelemetryEventPayload[] = [];
    let desiredStatus: "busy" | "idle" | undefined;

    const makeId = (kind: string, sub = ""): string =>
      deterministicEventId(`cm-dsh:${sessionId}:${seq >= 0 ? seq : ts}:${kind}:${sub}`);

    switch (event.type) {
      case "request/header": {
        const header = asObj(data.header);
        const cfg = asObj(header?.config);
        const prevModel = st.model;
        if (typeof cfg?.model === "string" && cfg.model) st.model = cfg.model;
        if (typeof cfg?.provider === "string" && cfg.provider) st.provider = cfg.provider;
        if (
          prevModel &&
          st.model &&
          prevModel !== st.model &&
          (data.reason === "change" || data.reason === "resume")
        ) {
          events.push({
            event_id: makeId("model.changed"),
            kind: "model.changed",
            source: "dsh",
            ts,
            data: { from: prevModel, to: st.model, source: "dsh" },
          });
        }
        break;
      }

      case "request/context": {
        if (typeof data.contextWindow === "number" && Number.isFinite(data.contextWindow)) {
          st.contextWindow = data.contextWindow;
        }
        if (typeof data.model === "string" && data.model) st.model = data.model;
        if (typeof data.provider === "string" && data.provider) st.provider = data.provider;
        break;
      }

      case "user/message": {
        const msg = asObj(data.message) ?? data;
        if (isInjectedSource(msg.source ?? data.source)) break;
        const prompt = extractTextFromContent(msg.content);
        if (!prompt) break;
        st.currentTurn += 1;
        st.inTurn = true;
        st.turnStartedAt = ts;
        st.turnCompletedEmitted = false;
        st.lastReplyParts = [];
        events.push({
          event_id: makeId("turn.started"),
          kind: "turn.started",
          source: "dsh",
          ts,
          data: {
            turn: st.currentTurn,
            prompt: clip(prompt),
            session: sessionId,
          },
        });
        desiredStatus = "busy";
        break;
      }

      case "tool/call": {
        const callId = typeof data.callId === "string" ? data.callId : "";
        const name = typeof data.name === "string" ? data.name : "tool";
        if (callId) {
          st.toolStarts.set(callId, { name, start: ts });
        }
        st.inTurn = true;
        const argsStr = stringifyArgs(data.arguments);
        events.push({
          event_id: makeId("tool.started", callId),
          kind: "tool.started",
          source: "dsh",
          ts,
          data: {
            tool: name,
            call_id: callId || null,
            args: argsStr,
          },
        });
        if (name === ASK_USER_TOOL || name === "AskUserQuestion") {
          const parsed = parseArgsObject(data.arguments);
          const questions = Array.isArray(parsed?.questions) ? parsed.questions : null;
          if (questions && questions.length > 0) {
            if (callId) st.questionCallIds.add(callId);
            events.push({
              event_id: makeId("agent.question", callId),
              kind: "agent.question",
              source: "dsh",
              ts,
              data: {
                call_id: callId || null,
                questions,
              },
            });
          }
        }
        desiredStatus = "busy";
        break;
      }

      case "tool/result": {
        const msg = asObj(data.message) ?? data;
        const callId = extractCallIdFromToolResult(data) ?? "";
        const started = callId ? st.toolStarts.get(callId) : undefined;
        if (callId) st.toolStarts.delete(callId);
        const toolName = started?.name ?? (typeof data.name === "string" ? data.name : "tool");
        const dur = started ? Math.max(0, ts - started.start) : undefined;
        const isErr = msg.isError === true || data.isError === true;
        const resultText = clip(extractTextFromContent(msg.content ?? data.content));
        const kind = isErr ? "tool.failed" : "tool.completed";
        const payload: Record<string, unknown> = {
          tool: toolName,
          call_id: callId || null,
          ok: !isErr,
        };
        if (dur !== undefined) payload.duration_ms = dur;
        if (isErr) payload.error = resultText || "tool error";
        else if (resultText) payload.result = resultText;
        events.push({
          event_id: makeId(kind, callId),
          kind,
          source: "dsh",
          ts,
          data: payload,
        });
        if (callId && st.questionCallIds.has(callId)) {
          st.questionCallIds.delete(callId);
          events.push({
            event_id: makeId("agent.question_answered", callId),
            kind: "agent.question_answered",
            source: "dsh",
            ts,
            data: { call_id: callId, answer: resultText },
          });
        }
        break;
      }

      case "assistant/message": {
        const turnNum =
          typeof data.turn === "number" && Number.isFinite(data.turn)
            ? data.turn
            : Math.max(st.currentTurn, 1);
        if (turnNum > st.currentTurn) st.currentTurn = turnNum;

        const usage = asObj(data.usage);
        if (usage) {
          const input = asFiniteInt(usage.inputTokens);
          const output = asFiniteInt(usage.outputTokens);
          const cacheRead = asFiniteInt(usage.cacheReadTokens);
          const cacheWrite = asFiniteInt(usage.cacheWriteTokens);
          if (input !== null || output !== null || cacheRead !== null || cacheWrite !== null) {
            const uData: Record<string, unknown> = {
              turn: turnNum,
              model: st.model ?? (typeof data.model === "string" ? data.model : "unknown"),
              input_tokens: input ?? 0,
              output_tokens: output ?? 0,
              cache_read_tokens: cacheRead ?? 0,
              cache_write_tokens: cacheWrite ?? 0,
            };
            if (st.contextWindow !== undefined) uData.context_window = st.contextWindow;
            events.push({
              event_id: makeId("usage.reported"),
              kind: "usage.reported",
              source: "dsh",
              ts,
              data: uData,
            });
          }
        }

        const msg = asObj(data.message) ?? data;
        const text = extractTextFromContent(msg.content);
        if (text) {
          st.lastReplyParts.push(text);
          if (hasToolCalls(msg.content)) {
            events.push({
              event_id: makeId("turn.message"),
              kind: "turn.message",
              source: "dsh",
              ts,
              data: { turn: turnNum, text: clip(text) },
            });
          }
        }
        break;
      }

      case "job/registered": {
        const tc = asObj(data.toolCall);
        const taskId =
          (typeof data.jobId === "string" && data.jobId) ||
          (typeof tc?.callId === "string" && tc.callId) ||
          "";
        if (!taskId) break;
        const startedAt =
          typeof data.startedAt === "number" && Number.isFinite(data.startedAt)
            ? data.startedAt
            : ts;
        const detail = typeof data.detail === "string" ? data.detail : "background job";
        st.jobs.set(taskId, { start: startedAt, detail });
        events.push({
          event_id: makeId("task.started", taskId),
          kind: "task.started",
          source: "dsh",
          ts: startedAt,
          data: {
            task_id: taskId,
            kind: "background",
            status: "running",
            detail: clip(detail, 2000),
          },
        });
        break;
      }

      case "job/settled": {
        const tc = asObj(data.toolCall);
        const taskId =
          (typeof data.jobId === "string" && data.jobId) ||
          (typeof tc?.callId === "string" && tc.callId) ||
          "";
        if (!taskId) break;
        const finishedAt =
          typeof data.finishedAt === "number" && Number.isFinite(data.finishedAt)
            ? data.finishedAt
            : ts;
        const job = st.jobs.get(taskId);
        st.jobs.delete(taskId);
        const dur = job ? Math.max(0, finishedAt - job.start) : undefined;
        const status = typeof data.status === "string" ? data.status : "completed";
        const detail = typeof data.detail === "string" ? data.detail : "";
        const payload: Record<string, unknown> = {
          task_id: taskId,
          kind: "background",
          status,
          detail: clip(detail, 2000),
        };
        if (dur !== undefined) payload.duration_ms = dur;
        events.push({
          event_id: makeId("task.completed", taskId),
          kind: "task.completed",
          source: "dsh",
          ts: finishedAt,
          data: payload,
        });
        break;
      }

      default:
        break;
    }

    return { events, desiredStatus };
  }

  onTurnStopping(sessionId: string, now = Date.now()): TrackerOutput {
    const st = this.stateFor(sessionId);
    const events: TelemetryEventPayload[] = [];
    if (!st.turnCompletedEmitted) {
      st.turnCompletedEmitted = true;
      const data: Record<string, unknown> = {
        session: sessionId,
        turn: Math.max(st.currentTurn, 1),
        stop_reason: "end_turn",
      };
      if (st.turnStartedAt !== null) {
        data.duration_ms = Math.max(0, now - st.turnStartedAt);
      }
      if (st.lastReplyParts.length > 0) {
        data.reply = clip(st.lastReplyParts.join("\n\n"));
      }
      events.push({
        kind: "turn.completed",
        source: "dsh",
        ts: now,
        data,
      });
    }
    st.inTurn = false;
    st.toolStarts.clear();
    st.questionCallIds.clear();
    st.lastReplyParts = [];
    st.turnStartedAt = null;
    return { events, desiredStatus: "idle" };
  }

  onAgentError(
    sessionId: string,
    error: unknown,
    now = Date.now(),
  ): TelemetryEventPayload {
    const errObj = asObj(error);
    const code =
      (error instanceof Error ? error.name : undefined) ??
      (typeof errObj?.code === "string" ? errObj.code : "agent_error");
    const message =
      error instanceof Error
        ? error.message
        : typeof errObj?.message === "string"
          ? errObj.message
          : String(error);
    return {
      kind: "error",
      source: "dsh",
      ts: now,
      data: {
        session: sessionId,
        code,
        message: clip(message, 4096),
      },
    };
  }
}

/** Fire-and-forget batch POST to Hub HTTP telemetry API. Never throws. */
export function postTelemetryEvents(
  hub: string,
  token: string,
  events: TelemetryEventPayload[],
  identity?: TelemetryIdentity,
): void {
  const base = hubHttpUrl(hub);
  if (!base || !token || events.length === 0) return;
  const payload: Record<string, unknown> = {
    events: events.slice(0, 100),
  };
  if (identity?.agentId) payload.agent_id = identity.agentId;
  if (identity?.address) payload.address = identity.address;
  const body = JSON.stringify(payload);
  fetch(`${base}/api/agents/telemetry`, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${token}`,
      "Content-Type": "application/json",
    },
    body,
  }).catch(() => {});
}
