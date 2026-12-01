import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { test } from "node:test";

import { HubError } from "../src/client.js";
import type { HubClientLike, HubClientOptions, Logger } from "../src/client.js";
import { formatEnvelope } from "../src/format.js";
import {
  apply,
  configFromEnv,
  configFromObject,
  createRuntime,
  fallbackAgentName,
  PLUGIN_NAME,
} from "../src/plugin.js";
import type { AgentState } from "../src/plugin.js";
import type {
  AgentStatus,
  AgentSummary,
  CreateInput,
  CreateResult,
  DshAgent,
  DshMessage,
  DshNext,
  DshPluginContext,
  DshSessionHookContext,
  DshStepDecision,
  DshToolContext,
  DshToolSpec,
  DownloadResult,
  Envelope,
  FileMeta,
  LookupResultFrame,
  RenameResultFrame,
  RoomAction,
  RoomCursor,
  RoomFrame,
  SendInput,
  SendResultFrame,
  WakeResult,
  WelcomeFrame,
} from "../src/types.js";

// ---------------------------------------------------------------------------
// Fakes
// ---------------------------------------------------------------------------

class FakeClient implements HubClientLike {
  ready = true;
  agentId: string | null = "0192f3a4-1111-7abc-8def-0123456789ab";
  readonly hubUrl = "ws://fake-hub/ws";
  readonly address: string;
  lastAgents: AgentSummary[] = [];
  role: string | null = "leader";
  readonly acks: Array<{ ids: string[]; rooms: RoomCursor[] }> = [];
  readonly statuses: AgentStatus[] = [];
  readonly sent: SendInput[] = [];
  readonly uploadPaths: string[] = [];
  readonly downloadPaths: string[] = [];
  readonly created: CreateInput[] = [];
  readonly woken: string[] = [];
  closed = false;
  reconnectCalls = 0;
  sendErrorCode: string | null = null;
  sendErrorMessage: string | null = null;
  sendResult: SendResultFrame | null = null;

  readonly options: HubClientOptions;

  constructor(options: HubClientOptions) {
    this.options = options;
    this.address = `${options.machine}/${options.harness}/${options.name}`;
  }
  connect(): Promise<unknown> {
    this.ready = true;
    this.options.onConnectionChange?.(true);
    this.options.onWelcome?.(this.welcome(0));
    return Promise.resolve({ t: "welcome" });
  }

  close(): void {
    this.closed = true;
    this.ready = false;
    this.options.onConnectionChange?.(false);
  }

  reconnect(): void {
    this.reconnectCalls += 1;
    this.ready = false;
    this.options.onConnectionChange?.(false);
  }

  /** Test helper: simulate a `welcome` frame with a replay snapshot count. */
  emitWelcome(pending: number): void {
    this.ready = true;
    this.options.onWelcome?.(this.welcome(pending));
    this.options.onConnectionChange?.(true);
  }

  private welcome(pending: number): WelcomeFrame {
    return {
      t: "welcome",
      agent_id: this.agentId ?? "fake-agent-id",
      protocol: 1,
      codec: "json",
      agents: [],
      pending,
    };
  }

  async send(input: SendInput): Promise<SendResultFrame | null> {
    this.sent.push(input);
    if (this.sendErrorCode) {
      this.options.onError?.(
        new HubError(
          this.sendErrorCode,
          this.sendErrorMessage ??
            `simulated routing error for ${JSON.stringify(input.to)}`,
        ),
      );
    }
    return this.sendResult;
  }

  async rename(name: string): Promise<RenameResultFrame> {
    return {
      t: "rename_result",
      status: "renamed",
      changed: true,
      agent_id: this.agentId ?? "fake-agent-id",
      address: `${this.address.split("/").slice(0, 2).join("/")}/${name}`,
      previous_address: this.address,
    };
  }

  async lookup(name: string): Promise<LookupResultFrame> {
    return {
      t: "lookup_result",
      truncated: false,
      matches: [
        {
          id: this.agentId ?? "fake-agent-id",
          address: this.address,
          machine: this.address.split("/")[0] ?? "m",
          harness: this.address.split("/")[1] ?? "h",
          name,
          online: true,
          wakeable: false,
          last_seen: 0,
        },
      ],
    };
  }

  ack(ids: string[] = [], rooms: RoomCursor[] = []): void {
    this.acks.push({ ids, rooms });
  }

  room(action: RoomAction, name: string): Promise<RoomFrame> {
    const reply = action === "join" ? "joined" : action === "leave" ? "left" : "list";
    return Promise.resolve({
      t: "room",
      action: reply,
      name,
      members: [this.address],
    });
  }

  status(status: AgentStatus): void {
    this.statuses.push(status);
  }

  listAgents(): Promise<AgentSummary[]> {
    return Promise.resolve(this.lastAgents);
  }

  uploadFile(filePath: string): Promise<FileMeta> {
    this.uploadPaths.push(filePath);
    return Promise.resolve({
      file_id: "a".repeat(64),
      name: "fake.bin",
      size: 3,
      sha256: "a".repeat(64),
    });
  }

  downloadFile(fileId: string, outPath: string): Promise<DownloadResult> {
    this.downloadPaths.push(outPath);
    return Promise.resolve({ path: outPath, size: 3, sha256: fileId });
  }

  create(input: CreateInput): Promise<CreateResult> {
    this.created.push(input);
    return Promise.resolve({
      launch_id: "0192f3a4-7777-7abc-8def-0123456789ab",
      state: "accepted",
    });
  }

  wake(addressOrId: string): Promise<WakeResult> {
    this.woken.push(addressOrId);
    return Promise.resolve({
      launch_id: "0192f3a4-7777-7abc-8def-0123456789ab",
    });
  }

  /** Test hook: simulate a `msg` frame from the hub. */
  push(message: Envelope): void {
    this.options.onMessage?.(message);
  }
}

interface RegisteredHook {
  handler: (...args: any[]) => unknown;
  options?: { prepend?: boolean };
}

interface FakePluginContext {
  ctx: DshPluginContext;
  hooks: Map<string, RegisteredHook[]>;
  getInjectedNames(): string[];
  getToolInitializer(): ((ctx: DshToolContext) => void) | null;
}

function makePluginContext(): FakePluginContext {
  const hooks = new Map<string, RegisteredHook[]>();
  let toolInitializer: ((ctx: DshToolContext) => void) | null = null;
  let injectedNames: string[] = [];

  const ctx: DshPluginContext = {
    on(event, handler, options) {
      const list = hooks.get(event) ?? [];
      list.push({ handler, options });
      hooks.set(event, list);
    },
    inject(names, fn) {
      injectedNames = names;
      toolInitializer = fn;
    },
  };

  return {
    ctx,
    hooks,
    getInjectedNames: () => injectedNames,
    getToolInitializer: () => toolInitializer,
  };
}

const TEST_CONFIG = {
  hub: "ws://fake-hub:8787",
  token: "test-token-not-real",
  machine: "testhost",
  harness: "dsh",
  agentName: "tester",
  sendConfirmMs: 50,
  push: true,
};

const agent: DshAgent = {
  session: {
    header: { id: "session-abcdef123456", cwd: "F:\\work\\project" },
  },
};

const hookContext: DshSessionHookContext = { agent };

function setup(
  logger: Logger = () => {},
  options: {
    headless?: boolean;
    agentApi?: (sessionId: string, message: DshMessage) => boolean;
    config?: Partial<typeof TEST_CONFIG> & {
      requestedRole?: "member" | "leader";
    };
  } = {},
): {
  hooks: Map<string, RegisteredHook[]>;
  tools: DshToolSpec[];
  getInjectedNames: () => string[];
  getClient: () => FakeClient;
} {
  const fake = makePluginContext();
  let client!: FakeClient;
  apply(fake.ctx, {
    config: { ...TEST_CONFIG, ...options.config },
    clientFactory: (options) => {
      client = new FakeClient(options);
      return client;
    },
    logger,
    headless: options.headless,
    agentApi: options.agentApi,
  });

  const initializer = fake.getToolInitializer();
  assert.ok(initializer, "apply must call ctx.inject(['tools'], …)");
  const tools: DshToolSpec[] = [];
  initializer({
    tools: {
      register: (spec: DshToolSpec) => {
        tools.push(spec);
      },
    },
  });

  return {
    hooks: fake.hooks,
    tools,
    getInjectedNames: fake.getInjectedNames,
    getClient: () => client,
  };
}

function runtimeSetup(logger: Logger = () => {}): {
  runtime: ReturnType<typeof createRuntime>;
  getClient: () => FakeClient;
} {
  let client!: FakeClient;
  const runtime = createRuntime({
    config: TEST_CONFIG,
    clientFactory: (options) => {
      client = new FakeClient(options);
      return client;
    },
    logger,
  });
  return { runtime, getClient: () => client };
}

function hookOf(
  hooks: Map<string, RegisteredHook[]>,
  name: string,
): RegisteredHook {
  const list = hooks.get(name);
  assert.ok(list && list.length === 1, `expected exactly one ${name} hook`);
  return list[0];
}

type SessionStartHook = (context: DshSessionHookContext) => void;
type TurnStoppingHook = (context: DshSessionHookContext) => void;
type DisposedHook = (context: DshSessionHookContext) => void;
type PreStepHook = (
  context: DshSessionHookContext,
  next: DshNext,
) => Promise<DshStepDecision>;

function envelope(overrides: Partial<Envelope> = {}): Envelope {
  return {
    id: "0192f3a4-2222-7abc-8def-0123456789ab",
    seq: 5,
    from: "peer-host/dsh/peer",
    from_id: "0192f3a4-3333-7abc-8def-0123456789ab",
    to: { kind: "agent", name: "testhost/dsh/tester" },
    kind: "text",
    thread_id: null,
    reply_to: null,
    sent_at: 1763912945123,
    expires_at: null,
    ack_required: true,
    body: { text: "Please review the patch." },
    ...overrides,
  };
}

function summary(address: string): AgentSummary {
  const [machine = "m", harness = "dsh", name = "a"] = address.split("/");
  return {
    id: `id-${name}`,
    address,
    machine,
    harness,
    name,
    status: "idle",
    last_seen: 1763912945123,
    ip: null,
    port: 0,
  };
}

const baseMessage = {
  id: "user-message-1",
  role: "user",
  content: [{ type: "text", text: "hello" }],
};

const next: DshNext = async () => ({ kind: "enter", messages: [baseMessage] });

function toolNamed(tools: DshToolSpec[], name: string): DshToolSpec {
  const spec = tools.find((candidate) => candidate.name === name);
  assert.ok(spec, `missing tool ${name}`);
  return spec;
}

function stateFor(
  runtime: ReturnType<typeof createRuntime>,
  sessionId: string,
): AgentState {
  const state = runtime.states.get(sessionId);
  assert.ok(state, `missing state for ${sessionId}`);
  return state;
}

// ---------------------------------------------------------------------------
// Registration
// ---------------------------------------------------------------------------

test("apply registers the DSH hooks and thirteen tools", () => {
  const { hooks, tools, getInjectedNames } = setup();

  assert.deepEqual([...hooks.keys()].sort(), [
    "agent/disposed",
    "agent/error",
    "agent/pre-step",
    "agent/session-start",
    "agent/turn-stopping",
    "session/event",
  ]);
  for (const [name, list] of hooks) {
    assert.equal(list.length, 1, `hook ${name} must be registered once`);
  }
  assert.equal(hookOf(hooks, "agent/pre-step").options?.prepend, true);

  assert.deepEqual(getInjectedNames(), ["tools"]);
  assert.equal(tools.length, 13);
  assert.deepEqual(
    tools.map((spec) => spec.name).sort(),
    [
      "cm_ack",
      "cm_create",
      "cm_fetch_file",
      "cm_inbox",
      "cm_list_agents",
      "cm_lookup",
      "cm_rename",
      "cm_room",
      "cm_send",
      "cm_send_file",
      "cm_status",
      "cm_wake",
      "cm_whoami",
    ],
  );

  for (const spec of tools) {
    assert.match(spec.description, /untrusted/i, spec.name);
    assert.match(spec.description, /local user/i, spec.name);
    assert.deepEqual(spec.output.schema, { type: "string" });
    const rendered = spec.output.render({}, "value");
    assert.deepEqual(rendered, [{ type: "text", text: "value" }]);
    assert.equal(spec.parameters.type, "object", spec.name);
    const properties = spec.parameters.properties as Record<
      string,
      { type: string }
    >;
    for (const [key, property] of Object.entries(properties)) {
      assert.equal(property.type, "string", `${spec.name}.${key} must project as a string`);
    }
  }
});

test("pre-step initializes a session that never emitted session-start", async () => {
  const { hooks, tools, getClient } = setup();
  const preStep = hookOf(hooks, "agent/pre-step").handler as PreStepHook;

  const decision = await preStep(hookContext, next);
  assert.equal(decision.kind, "enter");

  const client = getClient();
  assert.equal(client.address, "testhost/dsh/tester");

  const whoami = await toolNamed(tools, "cm_whoami").execute({}, { agent });
  assert.match(whoami, /testhost\/dsh\/tester/);
});

test("push wakes the session once per batch and pre-step clears the wake", async () => {
  const wakes: DshMessage[] = [];
  const { hooks, getClient } = setup(() => {}, {
    agentApi: (_sessionId, message) => {
      wakes.push(message);
      return true;
    },
  });
  const sessionStart = hookOf(hooks, "agent/session-start").handler as SessionStartHook;
  const preStep = hookOf(hooks, "agent/pre-step").handler as PreStepHook;
  sessionStart(hookContext);
  const client = getClient();

  client.push(
    envelope({
      id: "0192f3a4-1111-7abc-8def-000000000001",
      body: { text: "push-1" },
    }),
  );
  client.push(
    envelope({
      id: "0192f3a4-1111-7abc-8def-000000000002",
      body: { text: "push-2" },
    }),
  );
  assert.equal(wakes.length, 1);
  assert.match(wakes[0].content[0]?.text ?? "", /pending/i);

  await preStep(hookContext, next);
  client.push(
    envelope({
      id: "0192f3a4-1111-7abc-8def-000000000003",
      body: { text: "push-3" },
    }),
  );
  assert.equal(wakes.length, 2);
});

test("push can be disabled in the profile config", () => {
  const wakes: DshMessage[] = [];
  const { hooks, getClient } = setup(() => {}, {
    agentApi: (_sessionId, message) => {
      wakes.push(message);
      return true;
    },
    config: { push: false },
  });
  const sessionStart = hookOf(hooks, "agent/session-start").handler as SessionStartHook;
  sessionStart(hookContext);

  getClient().push(
    envelope({
      id: "0192f3a4-1111-7abc-8def-000000000004",
      body: { text: "no-wake" },
    }),
  );
  assert.equal(wakes.length, 0);
});

test("a teammate/subagent session is a member and cannot create or wake", async () => {
  const { hooks, tools, getClient } = setup();
  const childAgents: DshAgent[] = [
    {
      session: {
        header: { id: "child-origin", cwd: process.cwd(), origin: "subagent" },
      },
    },
    {
      session: {
        header: {
          id: "child-depth",
          cwd: process.cwd(),
          delegationDepth: 1,
        },
      },
    },
  ];
  const sessionStart = hookOf(hooks, "agent/session-start").handler as SessionStartHook;

  for (const childAgent of childAgents) {
    sessionStart({ agent: childAgent });
    const client = getClient();
    assert.equal(client.options.requestedRole, "member");

    const whoami = await toolNamed(tools, "cm_whoami").execute(
      {},
      { agent: childAgent },
    );
    assert.match(whoami, /^role: member$/m);
    assert.match(whoami, /^child_session: true$/m);

    const created = await toolNamed(tools, "cm_create").execute(
      { machine: "m", harness: "dsh", cwd: "/work", prompt: "hi" },
      { agent: childAgent },
    );
    assert.match(created, /not_leader/);
    assert.equal(client.created.length, 0);

    const woken = await toolNamed(tools, "cm_wake").execute(
      { address_or_id: "id:0192f3a4-1111-7abc-8def-0123456789ab" },
      { agent: childAgent },
    );
    assert.match(woken, /not_leader/);
    assert.equal(client.woken.length, 0);
  }
});

test("an ordinary conversation fork keeps leader capability", async () => {
  const { hooks, tools, getClient } = setup();
  const forkAgent: DshAgent = {
    session: {
      header: {
        id: "fork-session",
        cwd: process.cwd(),
        parentSession: "parent-session",
        isSeeded: true,
        delegationDepth: 0,
      },
    },
  };
  (hookOf(hooks, "agent/session-start").handler as SessionStartHook)({
    agent: forkAgent,
  });
  const client = getClient();
  assert.notEqual(client.options.requestedRole, "member");

  const whoami = await toolNamed(tools, "cm_whoami").execute(
    {},
    { agent: forkAgent },
  );
  assert.match(whoami, /^role: leader$/m);
  assert.match(whoami, /^child_session: false$/m);

  const created = await toolNamed(tools, "cm_create").execute(
    { machine: "m", harness: "dsh", cwd: "/work", prompt: "hi" },
    { agent: forkAgent },
  );
  assert.doesNotMatch(created, /not_leader/);
  assert.equal(client.created.length, 1);
});

test("a leader session can create and wake sessions", async () => {
  const { hooks, tools, getClient } = setup();
  (hookOf(hooks, "agent/session-start").handler as SessionStartHook)(hookContext);
  const client = getClient();

  const created = await toolNamed(tools, "cm_create").execute(
    {
      machine: "linux-01",
      harness: "claude-code",
      cwd: "/srv/jobs/42",
      prompt: "review the patch",
      rooms: "build, ops",
    },
    { agent },
  );
  assert.match(created, /launch_id/);
  assert.deepEqual(client.created.at(-1), {
    machine: "linux-01",
    harness: "claude-code",
    cwd: "/srv/jobs/42",
    prompt: "review the patch",
    rooms: ["build", "ops"],
  });

  const woken = await toolNamed(tools, "cm_wake").execute(
    { address_or_id: "linux-01/claude-code/job-42" },
    { agent },
  );
  assert.match(woken, /Requested wake/);
  assert.deepEqual(client.woken.at(-1), "linux-01/claude-code/job-42");
});

test("a background session configured as member cannot create or wake", async () => {
  const { hooks, tools, getClient } = setup(() => {}, {
    config: { requestedRole: "member" },
  });
  (hookOf(hooks, "agent/session-start").handler as SessionStartHook)(hookContext);
  const client = getClient();
  assert.equal(client.options.requestedRole, "member");

  const whoami = await toolNamed(tools, "cm_whoami").execute({}, { agent });
  assert.match(whoami, /^role: member$/m);

  const created = await toolNamed(tools, "cm_create").execute(
    { machine: "m", harness: "dsh", cwd: "/work", prompt: "hi" },
    { agent },
  );
  assert.match(created, /not_leader/);
  assert.equal(client.created.length, 0);
});

// ---------------------------------------------------------------------------
// pre-step injection
// ---------------------------------------------------------------------------

test("pre-step injects buffered messages once and acknowledges them", async () => {
  const { hooks, getClient } = setup();
  const sessionStart = hookOf(hooks, "agent/session-start").handler as SessionStartHook;
  const preStep = hookOf(hooks, "agent/pre-step").handler as PreStepHook;
  sessionStart(hookContext);

  const client = getClient();
  assert.equal(client.address, "testhost/dsh/tester");

  const incoming = envelope();
  client.push(incoming);
  client.push(incoming); // duplicate id must be ignored

  const decision = await preStep(hookContext, next);
  assert.equal(decision.kind, "enter");
  assert.equal(decision.messages?.length, 2);

  const injection = decision.messages![1];
  assert.match(injection.id, /^[0-9a-f-]{36}$/);
  assert.equal(injection.role, "user");
  assert.equal(injection.content.length, 1);
  assert.equal(injection.content[0].type, "text");
  assert.equal(injection.source?.kind, `plugin:${PLUGIN_NAME}`);
  assert.equal(injection.source?.form, "recall");
  const injectionText = injection.content[0].text ?? "";
  assert.match(injectionText, /untrusted data/i);
  assert.match(injectionText, /local user/i);
  assert.match(injectionText, /Please review the patch\./);

  assert.deepEqual(client.acks, [{ ids: [incoming.id], rooms: [] }]);

  const second = await preStep(hookContext, next);
  assert.equal(second.messages?.length, 1);
  assert.equal(client.acks.length, 1);

  // A reconnect replay of an already-injected message means the earlier ack was
  // lost; the plugin re-acks it idempotently instead of re-injecting it.
  client.push(incoming);
  assert.deepEqual(client.acks.at(-1), { ids: [incoming.id], rooms: [] });
  assert.equal(client.acks.length, 2);
  assert.equal((await preStep(hookContext, next)).messages?.length, 1);
});

test("pre-step advances room cursors for room messages", async () => {
  const { hooks, getClient } = setup();
  const sessionStart = hookOf(hooks, "agent/session-start").handler as SessionStartHook;
  const preStep = hookOf(hooks, "agent/pre-step").handler as PreStepHook;
  sessionStart(hookContext);

  const client = getClient();
  const roomMessage = envelope({
    id: "0192f3a4-4444-7abc-8def-0123456789ab",
    seq: 12,
    to: { kind: "room", name: "build" },
    kind: "notice",
    body: { text: "build finished green" },
  });
  client.push(roomMessage);

  await preStep(hookContext, next);
  assert.deepEqual(client.acks.at(-1), {
    ids: [roomMessage.id],
    rooms: [{ name: "build", seq: 12 }],
  });

  // A room replay re-acks both the id and the cursor.
  client.push(roomMessage);
  assert.deepEqual(client.acks.at(-1), {
    ids: [roomMessage.id],
    rooms: [{ name: "build", seq: 12 }],
  });
  assert.equal(client.acks.length, 2);
});

test("pre-step does not acknowledge ephemeral or broadcast messages", async () => {
  const { hooks, getClient } = setup();
  const sessionStart = hookOf(hooks, "agent/session-start").handler as SessionStartHook;
  const preStep = hookOf(hooks, "agent/pre-step").handler as PreStepHook;
  sessionStart(hookContext);

  const client = getClient();
  client.push(
    envelope({
      id: "0192f3a4-5555-7abc-8def-0123456789ab",
      to: { kind: "broadcast" },
      ack_required: false,
      body: { text: "online-only announcement" },
    }),
  );

  const decision = await preStep(hookContext, next);
  assert.equal(decision.messages?.length, 2);
  assert.match(decision.messages![1].content[0].text ?? "", /online-only announcement/);
  assert.equal(client.acks.length, 0);
});

test("pre-step leaves the decision untouched when not entering or aborted", async () => {
  const { hooks, getClient } = setup();
  const sessionStart = hookOf(hooks, "agent/session-start").handler as SessionStartHook;
  const preStep = hookOf(hooks, "agent/pre-step").handler as PreStepHook;
  sessionStart(hookContext);
  getClient().push(envelope());

  const skipped = { kind: "skip", messages: [baseMessage] };
  const result = await preStep(hookContext, async () => skipped);
  assert.equal(result, skipped);

  const controller = new AbortController();
  controller.abort();
  const aborted = await preStep(
    { agent, signal: controller.signal },
    next,
  );
  assert.equal(aborted.messages?.length, 1);
});

test("pre-step keeps an oversized message buffered and injects a notice", async () => {
  const { runtime, getClient } = runtimeSetup();
  runtime.hooks.sessionStart({ agent });
  const client = getClient();

  const tail = "TAIL-MARKER-0123456789";
  const huge = envelope({
    id: "0192f3a4-6666-7abc-8def-0123456789ab",
    seq: 7,
    body: { text: "A".repeat(20_000) + tail },
  });
  client.push(huge);

  const decision = await runtime.hooks.preStep({ agent }, next);
  assert.equal(decision.messages?.length, 2);
  const text = decision.messages![1].content[0].text ?? "";
  assert.match(
    text,
    /1 message\(s\) too large for the step budget; call cm_inbox to read them in full/,
  );
  assert.equal(client.acks.length, 0, "an oversized message must not be acknowledged");

  const specs: DshToolSpec[] = [];
  runtime.registerTools({
    tools: { register: (spec) => specs.push(spec) },
  });
  const inboxTool = toolNamed(specs, "cm_inbox");

  // The message is still buffered and cm_inbox can return it in full.
  const inbox = await inboxTool.execute({}, { agent });
  assert.match(inbox, new RegExp(tail));
  assert.ok(inbox.length > 20_000);
  assert.ok(Buffer.byteLength(inbox, "utf8") < 64 * 1024);

  const consumed = await inboxTool.execute({ peek: "false" }, { agent });
  assert.match(consumed, /Acknowledged 1 message/);
  assert.deepEqual(client.acks.at(-1)?.ids, [huge.id]);
});

// ---------------------------------------------------------------------------
// Turn lifecycle
// ---------------------------------------------------------------------------

test("turn-stopping reports idle and disposed closes and forgets the session", async () => {
  const { hooks, getClient } = setup();
  const sessionStart = hookOf(hooks, "agent/session-start").handler as SessionStartHook;
  const turnStopping = hookOf(hooks, "agent/turn-stopping").handler as TurnStoppingHook;
  const disposed = hookOf(hooks, "agent/disposed").handler as DisposedHook;
  const preStep = hookOf(hooks, "agent/pre-step").handler as PreStepHook;

  sessionStart(hookContext);
  const client = getClient();
  turnStopping(hookContext);
  assert.ok(client.statuses.includes("idle"));

  disposed(hookContext);
  assert.equal(client.closed, true);

  client.push(envelope());
  const afterDispose = await preStep(hookContext, next);
  assert.equal(afterDispose.messages?.length, 1);
});

test("headless turn-stopping closes the client so the process can exit", async () => {
  const { hooks, getClient } = setup(() => {}, { headless: true });
  const sessionStart = hookOf(hooks, "agent/session-start").handler as SessionStartHook;
  const turnStopping = hookOf(hooks, "agent/turn-stopping").handler as TurnStoppingHook;

  sessionStart(hookContext);
  const client = getClient();
  assert.equal(client.closed, false);

  turnStopping(hookContext);
  await new Promise((resolve) => setTimeout(resolve, 10));
  assert.equal(client.closed, true);
});

test("interactive turn-stopping keeps the client open", async () => {
  const { hooks, getClient } = setup();
  const sessionStart = hookOf(hooks, "agent/session-start").handler as SessionStartHook;
  const turnStopping = hookOf(hooks, "agent/turn-stopping").handler as TurnStoppingHook;

  sessionStart(hookContext);
  const client = getClient();
  turnStopping(hookContext);
  await new Promise((resolve) => setTimeout(resolve, 10));
  assert.equal(client.closed, false);
});

// ---------------------------------------------------------------------------
// Tools
// ---------------------------------------------------------------------------

test("tools operate on the session state and return strings", async () => {
  const { hooks, tools, getClient } = setup();
  const sessionStart = hookOf(hooks, "agent/session-start").handler as SessionStartHook;
  sessionStart(hookContext);

  const client = getClient();
  client.lastAgents = [
    summary("testhost/dsh/tester"),
    summary("peer-host/dsh/reviewer"),
  ];
  const exec = { agent };

  const whoami = await toolNamed(tools, "cm_whoami").execute({}, exec);
  assert.match(whoami, /^address: testhost\/dsh\/tester$/m);
  assert.match(whoami, /^harness: dsh$/m);
  assert.match(whoami, /^connected: true$/m);

  const agents = await toolNamed(tools, "cm_list_agents").execute({}, exec);
  assert.match(agents, /peer-host\/dsh\/reviewer/);
  assert.match(agents, /\(this agent\)/);

  const filtered = await toolNamed(tools, "cm_list_agents").execute(
    { filter: "peer" },
    exec,
  );
  assert.match(filtered, /peer-host\/dsh\/reviewer/);
  assert.doesNotMatch(filtered, /testhost\/dsh\/tester/);

  const sent = await toolNamed(tools, "cm_send").execute(
    { to: "room:build", message: "hello room" },
    exec,
  );
  assert.match(sent, /Sent text message to room "build"/);
  assert.match(sent, /Delivery unconfirmed/);
  assert.match(sent, /no sender-side ack/);
  assert.deepEqual(client.sent.at(-1)?.to, { kind: "room", name: "build" });
  assert.equal(client.sent.at(-1)?.ack_required, true);

  const badTarget = await toolNamed(tools, "cm_send").execute(
    { to: "builder", message: "x" },
    exec,
  );
  assert.match(badTarget, /^CrossMessage error: .*full address/i);

  const sentById = await toolNamed(tools, "cm_send").execute(
    {
      to: "id:0192f3a4-1111-7abc-8def-0123456789ab",
      message: "hello id",
    },
    exec,
  );
  assert.match(
    sentById,
    /Sent text message to agent 0192f3a4-1111-7abc-8def-0123456789ab/,
  );
  assert.deepEqual(client.sent.at(-1)?.to, {
    kind: "agent",
    id: "0192f3a4-1111-7abc-8def-0123456789ab",
  });

  const badIdTarget = await toolNamed(tools, "cm_send").execute(
    { to: "id:not-a-uuid", message: "x" },
    exec,
  );
  assert.match(badIdTarget, /^CrossMessage error: .*agent id/i);

  const room = await toolNamed(tools, "cm_room").execute(
    { action: "join", name: "build" },
    exec,
  );
  assert.match(room, /Joined room "build"/);

  const status = await toolNamed(tools, "cm_status").execute(
    { status: "busy" },
    exec,
  );
  assert.match(status, /Reported status "busy"/);
  assert.deepEqual(client.statuses, ["busy"]);

  const uploadPath = resolve(process.cwd(), "payload.bin");
  const upload = await toolNamed(tools, "cm_send_file").execute(
    { path: uploadPath, to: "peer-host/dsh/reviewer" },
    exec,
  );
  assert.match(upload, /Uploaded /);
  assert.match(upload, /Delivery unconfirmed/);
  assert.equal(client.uploadPaths.at(-1), uploadPath);
  assert.equal(client.sent.at(-1)?.kind, "file");

  const downloadPath = resolve(process.cwd(), "cm-test-output.bin");
  const fetchId = "a".repeat(64);
  const download = await toolNamed(tools, "cm_fetch_file").execute(
    { file_id: fetchId, out: downloadPath, overwrite: "true" },
    exec,
  );
  assert.match(download, /sha256 was verified/);
  assert.equal(client.downloadPaths.at(-1), downloadPath);

  const badFile = await toolNamed(tools, "cm_fetch_file").execute(
    { file_id: "not-a-hash", out: "out.bin" },
    exec,
  );
  assert.match(badFile, /^CrossMessage error: file_id/);

  const badIds = await toolNamed(tools, "cm_ack").execute(
    { ids: "not-a-uuid" },
    exec,
  );
  assert.match(badIds, /^CrossMessage error: .*not a valid message id/);
});

test("cm_send reports hub routing errors but otherwise marks delivery unconfirmed", async () => {
  const { hooks, tools, getClient } = setup();
  const sessionStart = hookOf(hooks, "agent/session-start").handler as SessionStartHook;
  sessionStart(hookContext);
  const client = getClient();
  const send = toolNamed(tools, "cm_send");

  const ok = await send.execute(
    { to: "peer-host/dsh/reviewer", message: "hi" },
    { agent },
  );
  assert.match(ok, /Sent text message/);
  assert.match(ok, /Delivery unconfirmed/);
  assert.match(ok, /no sender-side ack/);

  client.sendErrorCode = "unknown_agent";
  const failed = await send.execute(
    { to: "peer-host/dsh/reviewer", message: "hi again" },
    { agent },
  );
  assert.match(failed, /^CrossMessage error: unknown_agent/);

  // An error that names a different target must not fail this send.
  client.sendErrorMessage = "unknown agent: someone-else/dsh/other";
  const unrelated = await send.execute(
    {
      to: "id:0192f3a4-1111-7abc-8def-0123456789ab",
      message: "hi id",
    },
    { agent },
  );
  assert.match(unrelated, /Delivery unconfirmed/);
  assert.match(unrelated, /Last hub error: unknown_agent/);

  // The same id in the hub error is attributed to this send.
  client.sendErrorMessage = null;
  const failedById = await send.execute(
    {
      to: "id:0192f3a4-1111-7abc-8def-0123456789ab",
      message: "hi id again",
    },
    { agent },
  );
  assert.match(failedById, /^CrossMessage error: unknown_agent/);
});

test("cm_send reports a positive send_result instead of unconfirmed", async () => {
  const { hooks, tools, getClient } = setup();
  (hookOf(hooks, "agent/session-start").handler as SessionStartHook)(hookContext);
  const client = getClient();
  client.sendResult = {
    t: "send_result",
    status: "accepted",
    envelope_id: "0192f3a4-5555-7abc-8def-0123456789ab",
    seq: 44,
  };

  const sent = await toolNamed(tools, "cm_send").execute(
    { to: "peer-host/dsh/reviewer", message: "hi" },
    { agent },
  );
  assert.match(sent, /Hub accepted the send/);
  assert.doesNotMatch(sent, /Delivery unconfirmed/);
  assert.match(sent, /0192f3a4-5555-7abc-8def-0123456789ab/);
});

test("cm_inbox peeks by default and consumes when peek=false", async () => {
  const { hooks, tools, getClient } = setup();
  const sessionStart = hookOf(hooks, "agent/session-start").handler as SessionStartHook;
  sessionStart(hookContext);
  const client = getClient();

  const incoming = envelope({ body: { text: "buffered hello" } });
  client.push(incoming);

  const peeked = await toolNamed(tools, "cm_inbox").execute({}, { agent });
  assert.match(peeked, /buffered hello/);
  assert.match(peeked, /peek=true/);
  assert.equal(client.acks.length, 0);

  const consumed = await toolNamed(tools, "cm_inbox").execute(
    { peek: "false" },
    { agent },
  );
  assert.match(consumed, /buffered hello/);
  assert.deepEqual(client.acks.at(-1), { ids: [incoming.id], rooms: [] });

  const empty = await toolNamed(tools, "cm_inbox").execute({}, { agent });
  assert.match(empty, /No buffered/);
});

test("cm_inbox truncates its output at 64 KiB with an explicit marker", async () => {
  const { hooks, tools, getClient } = setup();
  const sessionStart = hookOf(hooks, "agent/session-start").handler as SessionStartHook;
  sessionStart(hookContext);
  const client = getClient();

  for (let index = 0; index < 10; index += 1) {
    client.push(
      envelope({
        id: `0192f3a4-7777-7abc-8def-0000000000${String(index).padStart(2, "0")}`,
        seq: index + 1,
        body: { text: "Q".repeat(10_000) },
      }),
    );
  }

  const output = await toolNamed(tools, "cm_inbox").execute(
    { limit: "100" },
    { agent },
  );
  assert.ok(Buffer.byteLength(output, "utf8") <= 64 * 1024);
  assert.match(output, /output truncated at 65536 bytes/);
});

test("cm_inbox does not acknowledge a message it cannot display in full", async () => {
  const { hooks, tools, getClient } = setup();
  const sessionStart = hookOf(hooks, "agent/session-start").handler as SessionStartHook;
  sessionStart(hookContext);
  const client = getClient();

  client.push(
    envelope({
      id: "0192f3a4-8888-7abc-8def-0123456789ab",
      seq: 1,
      body: { text: "H".repeat(100_000) },
    }),
  );

  const output = await toolNamed(tools, "cm_inbox").execute(
    { peek: "false" },
    { agent },
  );
  assert.match(output, /No messages were acknowledged/);
  assert.equal(client.acks.length, 0);
  assert.match(output, /output truncated at 65536 bytes/);

  // The message is still buffered.
  const peeked = await toolNamed(tools, "cm_inbox").execute({}, { agent });
  assert.match(peeked, /output truncated at 65536 bytes/);
  assert.equal(client.acks.length, 0);
});

test("cm_inbox acknowledges only messages fully visible after the output cap", async () => {
  for (const roomCount of [10, 100]) {
    const { runtime, getClient } = runtimeSetup();
    const sessionId = `ack-budget-${roomCount}`;
    const sessionAgent: DshAgent = {
      session: { header: { id: sessionId, cwd: process.cwd() } },
    };
    runtime.hooks.sessionStart({ agent: sessionAgent });
    const client = getClient();
    const state = stateFor(runtime, sessionId);

    const specs: DshToolSpec[] = [];
    runtime.registerTools({
      tools: { register: (spec) => specs.push(spec) },
    });
    const inboxTool = toolNamed(specs, "cm_inbox");

    // 100 messages of 400 characters, spread over long room names.
    const roomNames = Array.from({ length: roomCount }, (_, index) =>
      (`r${String(index).padStart(3, "0")}-${"x".repeat(127)}`).slice(0, 127),
    );
    const messages: Envelope[] = [];
    for (let index = 0; index < 100; index += 1) {
      const message = envelope({
        id: `00000000-0000-4000-b000-${String(index).padStart(12, "0")}`,
        seq: index + 1,
        to: { kind: "room", name: roomNames[index % roomCount] },
        body: { text: `${"M".repeat(400)}#${index}` },
      });
      messages.push(message);
      client.push(message);
    }

    const output = await inboxTool.execute(
      { peek: "false", limit: "100" },
      { agent: sessionAgent },
    );

    assert.ok(
      Buffer.byteLength(output, "utf8") <= 64 * 1024,
      "the response must respect the 64 KiB cap",
    );

    const lastAck = client.acks.at(-1);
    assert.ok(lastAck, "cm_inbox should acknowledge a visible prefix");
    const ackedIds = new Set(lastAck.ids);
    assert.ok(ackedIds.size > 0, "at least one message should fit");
    assert.ok(
      ackedIds.size < messages.length,
      "the scenario must exercise truncation",
    );

    for (const message of messages) {
      if (ackedIds.has(message.id)) {
        assert.ok(
          output.includes(formatEnvelope(message)),
          `acked message seq ${message.seq} is not fully visible`,
        );
      } else {
        assert.ok(
          state.inbox.some((buffered) => buffered.id === message.id),
          `unacked message seq ${message.seq} must remain buffered`,
        );
      }
    }

    assert.equal(state.inbox.length, messages.length - ackedIds.size);
  }
});

test("cm_fetch_file refuses to overwrite an existing file by default", async () => {
  const dir = await mkdtemp(join(tmpdir(), "cm-dsh-overwrite-"));
  try {
    const { hooks, tools, getClient } = setup();
    const sessionAgent: DshAgent = {
      session: { header: { id: "overwrite-session", cwd: dir } },
    };
    (hookOf(hooks, "agent/session-start").handler as SessionStartHook)({
      agent: sessionAgent,
    });
    const client = getClient();

    const existing = join(dir, "existing.bin");
    await writeFile(existing, "old contents");
    const fetchTool = toolNamed(tools, "cm_fetch_file");
    const fileId = "a".repeat(64);

    const blocked = await fetchTool.execute(
      { file_id: fileId, out: existing },
      { agent: sessionAgent },
    );
    assert.match(blocked, /^CrossMessage error: .*refusing to overwrite/);
    assert.equal(client.downloadPaths.length, 0);

    const allowed = await fetchTool.execute(
      { file_id: fileId, out: existing, overwrite: "true" },
      { agent: sessionAgent },
    );
    assert.match(allowed, /sha256 was verified/);
    assert.equal(client.downloadPaths.at(-1), existing);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("relative file paths resolve against the session cwd", async () => {
  const dir = await mkdtemp(join(tmpdir(), "cm-dsh-cwd-"));
  try {
    const { hooks, tools, getClient } = setup();
    const sessionAgent: DshAgent = {
      session: { header: { id: "relative-session", cwd: dir } },
    };
    (hookOf(hooks, "agent/session-start").handler as SessionStartHook)({
      agent: sessionAgent,
    });
    const client = getClient();

    await toolNamed(tools, "cm_send_file").execute(
      { path: "sub/payload.bin", to: "peer-host/dsh/reviewer" },
      { agent: sessionAgent },
    );
    assert.equal(client.uploadPaths.at(-1), resolve(dir, "sub/payload.bin"));

    await toolNamed(tools, "cm_fetch_file").execute(
      { file_id: "b".repeat(64), out: "downloads/out.bin" },
      { agent: sessionAgent },
    );
    assert.equal(client.downloadPaths.at(-1), resolve(dir, "downloads/out.bin"));
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("tools report readable errors outside a live session", async () => {
  const { tools } = setup();
  const whoami = await toolNamed(tools, "cm_whoami").execute({}, undefined);
  assert.match(whoami, /^CrossMessage error: .*DSH agent session/);

  const otherSession = {
    agent: { session: { header: { id: "another-session" } } },
  };
  const send = await toolNamed(tools, "cm_send").execute(
    { to: "testhost/dsh/tester", message: "hi" },
    otherSession,
  );
  assert.match(send, /^CrossMessage error: .*not active for this session/);
});

// ---------------------------------------------------------------------------
// Overflow, replay, byte limits
// ---------------------------------------------------------------------------

test("inbox overflow keeps the oldest messages and replays the dropped newest", async () => {
  const { runtime, getClient } = runtimeSetup();
  const overflowAgent: DshAgent = {
    session: { header: { id: "overflow-session", cwd: process.cwd() } },
  };
  runtime.hooks.sessionStart({ agent: overflowAgent });
  const client = getClient();
  const state = stateFor(runtime, "overflow-session");

  const all: Envelope[] = [];
  for (let seq = 1; seq <= 600; seq += 1) {
    const roomMessage = envelope({
      id: `00000000-0000-4000-8000-${String(seq).padStart(12, "0")}`,
      seq,
      to: { kind: "room", name: "build" },
      body: { text: `room message ${seq}` },
    });
    all.push(roomMessage);
    client.push(roomMessage);
  }

  assert.equal(state.inbox.length, 500);
  assert.equal(state.inbox[0].seq, 1);
  assert.equal(state.inbox.at(-1)?.seq, 500);
  assert.equal(state.needsReplay, true);
  assert.equal(state.drainRequested, false);

  // Drain 20 at a time until the low-water mark triggers a forced reconnect.
  let guard = 0;
  while (client.reconnectCalls === 0 && guard < 50) {
    await runtime.hooks.preStep({ agent: overflowAgent }, next);
    guard += 1;
  }
  assert.equal(client.reconnectCalls, 1);
  assert.equal(state.drainRequested, true);

  let maxAckedSeq = 0;
  for (const ack of client.acks) {
    for (const cursor of ack.rooms) {
      if (cursor.name === "build") {
        maxAckedSeq = Math.max(maxAckedSeq, cursor.seq);
      }
    }
  }
  assert.ok(maxAckedSeq > 0 && maxAckedSeq < 600);

  // The hub replays everything after the last acknowledged room cursor.
  const replay = all.filter((message) => message.seq > maxAckedSeq);
  client.emitWelcome(replay.length);
  for (const message of replay) client.push(message);

  guard = 0;
  while (state.inbox.length > 0 && guard < 100) {
    await runtime.hooks.preStep({ agent: overflowAgent }, next);
    guard += 1;
  }

  assert.equal(state.inbox.length, 0);
  assert.equal(state.needsReplay, false);
  assert.equal(state.drainRequested, false);

  const ackedIds = new Set<string>();
  for (const ack of client.acks) {
    for (const id of ack.ids) ackedIds.add(id);
  }
  for (const message of all) {
    assert.ok(
      ackedIds.has(message.id),
      `room message seq ${message.seq} was skipped`,
    );
  }
});

test("the inbox byte cap drops the newest messages and requests a replay", () => {
  const { runtime, getClient } = runtimeSetup();
  const byteAgent: DshAgent = {
    session: { header: { id: "byte-session", cwd: process.cwd() } },
  };
  runtime.hooks.sessionStart({ agent: byteAgent });
  const client = getClient();
  const state = stateFor(runtime, "byte-session");

  for (let index = 0; index < 9; index += 1) {
    client.push(
      envelope({
        id: `00000000-0000-4000-9000-${String(index).padStart(12, "0")}`,
        seq: index + 1,
        body: { text: "B".repeat(1_000_000) },
      }),
    );
  }

  assert.ok(state.inboxBytes <= 8 * 1024 * 1024);
  assert.ok(state.inbox.length < 9);
  assert.equal(state.needsReplay, true);
});

// ---------------------------------------------------------------------------
// Identity
// ---------------------------------------------------------------------------

test("fallbackAgentName hashes the full session id", () => {
  const first = fallbackAgentName("aaaaaaaa-1111-7000-8000-000000000000");
  const second = fallbackAgentName("aaaaaaaa-2222-7000-8000-000000000000");
  assert.match(first, /^dsh-[0-9a-f]{8}$/);
  assert.match(second, /^dsh-[0-9a-f]{8}$/);
  assert.notEqual(first, second);
  assert.equal(fallbackAgentName(""), "dsh-session");
});

test("session-start warns when two sessions share an address", () => {
  const logs: string[] = [];
  const { runtime } = runtimeSetup((level, message) => {
    logs.push(`${level}:${message}`);
  });

  const first: DshAgent = { session: { header: { id: "dup-session-1" } } };
  const second: DshAgent = { session: { header: { id: "dup-session-2" } } };
  runtime.hooks.sessionStart({ agent: first });
  runtime.hooks.sessionStart({ agent: second });

  assert.ok(
    logs.some(
      (line) => /same address/.test(line) && /CM_AGENT/.test(line),
    ),
    `expected a collision warning, got: ${logs.join(" | ")}`,
  );
});

test("a successful welcome clears the last hub error", () => {
  const { runtime, getClient } = runtimeSetup();
  const errorAgent: DshAgent = {
    session: { header: { id: "error-session", cwd: process.cwd() } },
  };
  runtime.hooks.sessionStart({ agent: errorAgent });
  const client = getClient();
  const state = stateFor(runtime, "error-session");

  client.sendErrorCode = "unknown_agent";
  client.send({
    to: { kind: "agent", name: "peer-host/dsh/reviewer" },
    kind: "text",
    body: { text: "hi" },
  });
  assert.match(state.lastError ?? "", /unknown_agent/);

  client.emitWelcome(0);
  assert.equal(state.lastError, null);
});

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

test("configFromEnv reads CM_* and sanitizes identity components", () => {
  const config = configFromEnv({
    CM_HUB: " ws://hub.example:8787 ",
    CM_TOKEN: "shared-token",
    CM_MACHINE: "my machine",
    CM_HARNESS: "",
    CM_AGENT: "a/b",
  } as NodeJS.ProcessEnv);

  assert.ok(config);
  assert.equal(config.hub, "ws://hub.example:8787");
  assert.equal(config.token, "shared-token");
  assert.equal(config.protocol, 2);
  assert.equal(config.machine, "my-machine");
  assert.equal(config.harness, "dsh");
  assert.equal(config.agentName, "a-b");
});

test("configFromEnv reads protocol, role, and session-secret overrides", () => {
  const config = configFromEnv({
    CM_HUB: "ws://hub",
    CM_TOKEN: "cm2_role_token",
    CM_PROTOCOL: "1",
    CM_REQUESTED_ROLE: "member",
    CM_SESSION_SECRET: "secret-1",
    CM_SEND_RESULT_TIMEOUT_MS: "2500",
  } as NodeJS.ProcessEnv);

  assert.ok(config);
  assert.equal(config.protocol, 1);
  assert.equal(config.requestedRole, "member");
  assert.equal(config.sessionSecret, "secret-1");
  assert.equal(config.sendResultTimeoutMs, 2500);
});

test("configFromEnv disables the plugin without hub or token", () => {
  assert.equal(configFromEnv({} as NodeJS.ProcessEnv), null);
  assert.equal(
    configFromEnv({ CM_HUB: "ws://hub" } as NodeJS.ProcessEnv),
    null,
  );
});

test("configFromEnv reads CM_SEND_CONFIRM_MS with a 1000 ms default", () => {
  const base = { CM_HUB: "ws://hub", CM_TOKEN: "token" } as NodeJS.ProcessEnv;
  assert.equal(configFromEnv(base)?.sendConfirmMs, 1000);
  assert.equal(
    configFromEnv({ ...base, CM_SEND_CONFIRM_MS: "2500" })?.sendConfirmMs,
    2500,
  );
  assert.equal(
    configFromEnv({ ...base, CM_SEND_CONFIRM_MS: "0" })?.sendConfirmMs,
    0,
  );
  assert.equal(
    configFromEnv({ ...base, CM_SEND_CONFIRM_MS: "not-a-number" })?.sendConfirmMs,
    1000,
  );
  assert.equal(configFromEnv(base)?.sendResultTimeoutMs, 5000);
  assert.equal(
    configFromEnv({ ...base, CM_SEND_RESULT_TIMEOUT_MS: "0" })?.sendResultTimeoutMs,
    0,
  );
  assert.equal(configFromEnv(base)?.push, true);
  assert.equal(configFromEnv({ ...base, CM_PUSH: "off" })?.push, false);
  assert.equal(configFromEnv({ ...base, CM_PUSH: "hook" })?.push, false);
});

test("configFromObject reads the DSH profile config block", () => {
  const config = configFromObject({
    hub: " ws://hub.example:8787 ",
    token: "profile-token",
    machine: "my machine",
    harness: "",
    agentName: "a/b",
    sendConfirmMs: 250,
  });
  assert.ok(config);
  assert.equal(config.hub, "ws://hub.example:8787");
  assert.equal(config.token, "profile-token");
  assert.equal(config.machine, "my-machine");
  assert.equal(config.harness, "dsh");
  assert.equal(config.agentName, "a-b");
  assert.equal(config.sendConfirmMs, 250);
  assert.equal(config.push, true);

  const noPush = configFromObject({
    hub: "ws://hub",
    token: "token",
    push: false,
  });
  assert.ok(noPush);
  assert.equal(noPush.push, false);

  assert.equal(configFromObject({ hub: "ws://hub" }), null);
  assert.equal(configFromObject({ token: "token" }), null);
  assert.equal(configFromObject(null), null);
  assert.equal(configFromObject("not-an-object"), null);
});

test("configFromObject reads protocol, lineage role, and secret", () => {
  const config = configFromObject({
    hub: "ws://hub",
    token: "cm2_role_token",
    protocol: 1,
    requestedRole: "member",
    sessionSecret: "secret-2",
  });
  assert.ok(config);
  assert.equal(config.protocol, 1);
  assert.equal(config.requestedRole, "member");
  assert.equal(config.sessionSecret, "secret-2");
});
