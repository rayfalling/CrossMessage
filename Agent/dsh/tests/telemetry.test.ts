import assert from "node:assert/strict";
import test from "node:test";
import {
  DshTelemetryTracker,
  hubHttpUrl,
} from "../src/telemetry.js";
import { createRuntime } from "../src/plugin.js";
import type { HubClientLike, HubClientOptions } from "../src/client.js";
import type { TelemetryEventPayload, TelemetryIdentity } from "../src/telemetry.js";

test("hubHttpUrl converts ws and wss hub URLs to http/https", () => {
  assert.equal(hubHttpUrl("ws://10.107.12.120:8787"), "http://10.107.12.120:8787");
  assert.equal(hubHttpUrl("ws://10.107.12.120:8787/ws"), "http://10.107.12.120:8787");
  assert.equal(hubHttpUrl("wss://hub.example.com/ws/"), "https://hub.example.com");
  assert.equal(hubHttpUrl("http://127.0.0.1:8787/"), "http://127.0.0.1:8787");
  assert.equal(hubHttpUrl(""), "");
});

test("DshTelemetryTracker maps usage, tools, AskUserQuestion, jobs, and turns", () => {
  const tracker = new DshTelemetryTracker();
  const sid = "dsh-sess-1";

  // 1. Model header & context window
  let out = tracker.onSessionEvent(sid, {
    seq: 1,
    time: 1000,
    type: "request/header",
    data: { header: { config: { model: "deepseek-reasoner", provider: "deepseek-official" } } },
  });
  assert.equal(out.events.length, 0);

  tracker.onSessionEvent(sid, {
    seq: 2,
    time: 1001,
    type: "request/context",
    data: { contextWindow: 128000 },
  });

  // 2. Injected plugin message must be ignored; real user message emits turn.started + busy
  out = tracker.onSessionEvent(sid, {
    seq: 3,
    time: 1005,
    type: "user/message",
    data: {
      source: { kind: "plugin", form: "notice" },
      content: [{ type: "text", text: "injected" }],
    },
  });
  assert.equal(out.events.length, 0);

  out = tracker.onSessionEvent(sid, {
    seq: 4,
    time: 1010,
    type: "user/message",
    data: {
      source: { kind: "user" },
      content: [{ type: "text", text: "Run the build and check tests" }],
    },
  });
  assert.equal(out.desiredStatus, "busy");
  assert.equal(out.events.length, 1);
  assert.equal(out.events[0].kind, "turn.started");
  assert.equal(out.events[0].data.prompt, "Run the build and check tests");

  // 3. Tool call + background job + result
  out = tracker.onSessionEvent(sid, {
    seq: 5,
    time: 1100,
    type: "tool/call",
    data: { callId: "c1", name: "bash", arguments: JSON.stringify({ command: "cargo test" }) },
  });
  assert.equal(out.events[0].kind, "tool.started");
  assert.equal(out.events[0].data.tool, "bash");
  assert.equal(out.events[0].data.call_id, "c1");

  out = tracker.onSessionEvent(sid, {
    seq: 6,
    time: 1120,
    type: "job/registered",
    data: { toolCall: { callId: "c1" }, jobId: "job-42", startedAt: 1120, detail: "cargo test" },
  });
  assert.equal(out.events[0].kind, "task.started");
  assert.equal(out.events[0].data.task_id, "job-42");

  out = tracker.onSessionEvent(sid, {
    seq: 7,
    time: 1500,
    type: "tool/result",
    data: { message: { source: { callId: "c1" }, content: [{ type: "text", text: "ok 10 passed" }], isError: false } },
  });
  assert.equal(out.events[0].kind, "tool.completed");
  assert.equal(out.events[0].data.tool, "bash");
  assert.equal(out.events[0].data.duration_ms, 400);
  assert.equal(out.events[0].data.result, "ok 10 passed");

  out = tracker.onSessionEvent(sid, {
    seq: 8,
    time: 1550,
    type: "job/settled",
    data: { toolCall: { callId: "c1" }, jobId: "job-42", finishedAt: 1550, status: "completed", detail: "exit code: 0" },
  });
  assert.equal(out.events[0].kind, "task.completed");
  assert.equal(out.events[0].data.duration_ms, 430);

  // 4. AskUserQuestion call & answer
  out = tracker.onSessionEvent(sid, {
    seq: 9,
    time: 1600,
    type: "tool/call",
    data: {
      callId: "q1",
      name: "ask_user_question",
      arguments: JSON.stringify({
        questions: [{ header: "Env", question: "Deploy now?", options: [{ label: "Yes", description: "go" }] }],
      }),
    },
  });
  assert.deepEqual(out.events.map((e) => e.kind), ["tool.started", "agent.question"]);

  out = tracker.onSessionEvent(sid, {
    seq: 10,
    time: 2600,
    type: "tool/result",
    data: { message: { toolCallId: "q1", content: [{ type: "text", text: "Yes" }] } },
  });
  assert.deepEqual(out.events.map((e) => e.kind), ["tool.completed", "agent.question_answered"]);
  assert.equal(out.events[1].data.answer, "Yes");

  // 5. Assistant message with usage + final reply -> turnStopping emits turn.completed
  out = tracker.onSessionEvent(sid, {
    seq: 11,
    time: 3000,
    type: "assistant/message",
    data: {
      turn: 1,
      usage: { inputTokens: 1200, outputTokens: 150, cacheReadTokens: 900, cacheWriteTokens: 50 },
      message: { content: [{ type: "text", text: "Build and tests passed." }] },
    },
  });
  assert.equal(out.events.length, 1);
  assert.equal(out.events[0].kind, "usage.reported");
  assert.equal(out.events[0].data.model, "deepseek-reasoner");
  assert.equal(out.events[0].data.input_tokens, 1200);
  assert.equal(out.events[0].data.cache_read_tokens, 900);
  assert.equal(out.events[0].data.context_window, 128000);

  const stopOut = tracker.onTurnStopping(sid, 3100);
  assert.equal(stopOut.desiredStatus, "idle");
  assert.equal(stopOut.events.length, 1);
  assert.equal(stopOut.events[0].kind, "turn.completed");
  assert.equal(stopOut.events[0].data.reply, "Build and tests passed.");
  assert.equal(stopOut.events[0].data.duration_ms, 2090);

  // Duplicate seq is ignored
  assert.equal(tracker.onSessionEvent(sid, { seq: 11, time: 3000, type: "assistant/message", data: {} }).events.length, 0);
});

test("plugin runtime wires sessionEvent and agentError to telemetry transport", () => {
  const sent: Array<{ hub: string; events: TelemetryEventPayload[]; identity?: TelemetryIdentity }> = [];
  const statuses: string[] = [];

  const fakeClient: HubClientLike = {
    ready: true,
    agentId: "0192f3a4-0000-7000-8000-000000000099",
    address: "win-dsh/dsh/worker",
    hubUrl: "ws://10.107.12.120:8787",
    lastAgents: [],
    listAgents: async () => [],
    connect: async () => ({
      t: "welcome",
      agent_id: "0192f3a4-0000-7000-8000-000000000099",
      protocol: 2,
      codec: "json",
      agents: [],
      pending: 0,
    }),
    reconnect: async () => ({
      t: "welcome",
      agent_id: "0192f3a4-0000-7000-8000-000000000099",
      protocol: 2,
      codec: "json",
      agents: [],
      pending: 0,
    }),
    close: () => {},
    send: async () => null,
    ack: () => {},
    room: async () => ({ t: "room", action: "list", name: "r", members: [] }),
    status: (s) => { statuses.push(s); },
    rename: async () => ({
      t: "rename_result",
      status: "renamed",
      changed: true,
      agent_id: "0192f3a4-0000-7000-8000-000000000099",
      address: "m/dsh/a",
      previous_address: "m/dsh/a",
    }),
    lookup: async () => ({ t: "lookup_result", truncated: false, matches: [] }),
    create: async () => ({}),
    wake: async () => ({}),
    uploadFile: async () => ({ file_id: "", name: "", size: 0, sha256: "" }),
    downloadFile: async () => ({ path: "", size: 0, sha256: "" }),
  };

  const runtime = createRuntime({
    config: {
      hub: "ws://10.107.12.120:8787",
      token: "tok-123",
      machine: "win-dsh",
      harness: "dsh",
      agentName: "worker",
    },
    clientFactory: (_opts: HubClientOptions) => fakeClient,
    telemetryTransport: (hub, _token, events, identity) => {
      sent.push({ hub, events, identity });
    },
  });

  const session = { id: "s-live", header: { id: "s-live", cwd: "/work" } };
  runtime.hooks.sessionStart({ agent: { session } });

  runtime.hooks.sessionEvent(session, {
    seq: 1,
    time: 5000,
    type: "user/message",
    data: { source: { kind: "user" }, content: [{ type: "text", text: "Hello DSH" }] },
  });
  runtime.hooks.sessionEvent(session, {
    seq: 2,
    time: 5100,
    type: "tool/call",
    data: { callId: "tc1", name: "read", arguments: '{"path":"a.ts"}' },
  });
  runtime.hooks.sessionEvent(session, {
    seq: 3,
    time: 5200,
    type: "assistant/message",
    data: { usage: { inputTokens: 800, outputTokens: 40, cacheReadTokens: 600 }, message: { content: [{ type: "text", text: "Hi!" }] } },
  });
  runtime.hooks.agentError({ agent: { session }, error: new Error("boom") });
  runtime.hooks.turnStopping({ agent: { session } });

  const allKinds = sent.flatMap((batch) => batch.events.map((e) => e.kind));
  assert.deepEqual(allKinds, [
    "turn.started",
    "tool.started",
    "usage.reported",
    "error",
    "turn.completed",
  ]);
  assert.equal(sent[0].identity?.agentId, "0192f3a4-0000-7000-8000-000000000099");
  assert.equal(sent[0].identity?.address, "win-dsh/dsh/worker");
  assert.ok(statuses.includes("busy"));
  assert.equal(statuses.at(-1), "idle");
});

test("DshTelemetryTracker reports a model switch seen first in request/context", () => {
  const tracker = new DshTelemetryTracker();
  const send = (seq: number, type: string, data: Record<string, unknown>) =>
    tracker.onSessionEvent("dsh-switch", { seq, time: 1000 + seq, type, data }).events;
  const header = (model: string, reason: string) => ({ reason, header: { config: { model } } });

  assert.deepEqual(send(1, "request/header", header("model-a", "initial")), []);
  const changed = send(2, "request/context", { model: "model-b" });
  assert.deepEqual(changed.map((e) => [e.kind, e.data]), [
    ["model.changed", { from: "model-a", to: "model-b", source: "dsh" }],
  ]);
  // The header repeating the same switch must not report it twice.
  assert.deepEqual(send(3, "request/header", header("model-b", "change")), []);

  const usage = (seq: number, extra: Record<string, unknown>) =>
    send(seq, "assistant/message", { usage: { inputTokens: 1 }, ...extra })[0].data.model;
  assert.equal(usage(4, {}), "model-b");
  assert.equal(usage(5, { model: "model-c" }), "model-c");
});
