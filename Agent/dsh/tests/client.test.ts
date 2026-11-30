import assert from "node:assert/strict";
import { test } from "node:test";

import { HubClient, HubError } from "../src/client.js";

interface ClientInternals {
  welcomed: boolean;
  ws: { send(data: string | Uint8Array): void; close(code?: number, reason?: string): void };
  connecting: boolean;
  handleOpen(ws: unknown): void;
  handleMessage(ws: unknown, event: { data?: unknown }): void;
  handleWelcome(frame: unknown): void;
}

function internals(client: HubClient): ClientInternals {
  return client as unknown as ClientInternals;
}

/** A HubClient whose transport is stubbed; `welcomed` makes it "ready". */
function stubbedClient(): { client: HubClient; send(ws: ClientInternals, value: unknown): void } {
  const client = new HubClient({
    hub: "ws://fake-hub:8787",
    token: "test-token",
    protocol: 1,
    machine: "testhost",
    harness: "dsh",
    name: "tester",
    reconnect: false,
    requestTimeoutMs: 5_000,
    logger: () => {},
  });
  const io = internals(client);
  io.welcomed = true;
  io.ws = { send() {}, close() {} };
  return {
    client,
    send(target, value) {
      target.handleMessage(target.ws, { data: JSON.stringify(value) });
    },
  };
}

test("room replies correlate by reply action and name, not name alone", async () => {
  const { client, send } = stubbedClient();
  const io = internals(client);
  try {
    const listPromise = client.room("list", "build");
    const joinPromise = client.room("join", "build");

    send(io, {
      t: "room",
      action: "list",
      name: "build",
      members: ["peer-host/dsh/reviewer"],
    });
    const listFrame = await listPromise;
    assert.equal(listFrame.action, "list");

    let joinSettled = false;
    void joinPromise.then(() => {
      joinSettled = true;
    });
    await new Promise((resolve) => setTimeout(resolve, 0));
    assert.equal(joinSettled, false, "the join waiter must not consume the list reply");

    send(io, {
      t: "room",
      action: "joined",
      name: "build",
      members: ["peer-host/dsh/reviewer"],
    });
    const joined = await joinPromise;
    assert.equal(joined.action, "joined");
  } finally {
    client.close();
  }
});

test("a room reply for another room does not resolve a pending waiter", async () => {
  const { client, send } = stubbedClient();
  const io = internals(client);
  try {
    const joinPromise = client.room("join", "build");
    let settled = false;
    void joinPromise.then(() => {
      settled = true;
    });

    send(io, {
      t: "room",
      action: "joined",
      name: "other-room",
      members: [],
    });
    await new Promise((resolve) => setTimeout(resolve, 0));
    assert.equal(settled, false);

    send(io, { t: "room", action: "joined", name: "build", members: [] });
    const frame = await joinPromise;
    assert.equal(frame.name, "build");
  } finally {
    client.close();
  }
});

test("an internal hub error rejects in-flight room requests", async () => {
  const { client, send } = stubbedClient();
  const io = internals(client);
  try {
    const leavePromise = client.room("leave", "build");
    send(io, {
      t: "error",
      code: "internal",
      message: "cursor delete failed",
    });
    await assert.rejects(
      leavePromise,
      (error: unknown) => error instanceof HubError && error.code === "internal",
    );
  } finally {
    client.close();
  }
});

test("a protocol 2 hello uses token + requested_role and carries no credential", () => {
  const sent: Array<Record<string, any>> = [];
  const client = new HubClient({
    hub: "ws://fake-hub:8787",
    token: "cm2_role_token",
    protocol: 2,
    requestedRole: "member",
    session: "session-1",
    sessionSecret: "proof-1",
    machine: "testhost",
    harness: "dsh",
    name: "tester",
    reconnect: false,
    logger: () => {},
  });
  const io = internals(client);
  const ws = {
    send(data: string | Uint8Array) {
      sent.push(JSON.parse(String(data)) as Record<string, any>);
    },
    close() {},
  };
  io.ws = ws;
  io.connecting = true;
  io.handleOpen(ws);

  assert.equal(sent.length, 1);
  const hello = sent[0]!;
  assert.equal(hello.t, "hello");
  assert.equal(hello.protocol, 2);
  assert.equal(hello.token, "cm2_role_token");
  assert.equal(hello.credential, undefined);
  assert.equal(hello.requested_role, "member");
  assert.deepEqual(hello.codecs, ["msgpack", "json"]);
  assert.equal(hello.agent.session, "session-1");
  assert.equal(hello.agent.session_secret, "proof-1");
});

test("a legacy protocol 1 hello stays JSON with no role request", () => {
  const sent: Array<Record<string, any>> = [];
  const client = new HubClient({
    hub: "ws://fake-hub:8787",
    token: "shared-token",
    protocol: 1,
    machine: "testhost",
    harness: "dsh",
    name: "tester",
    reconnect: false,
    logger: () => {},
  });
  const io = internals(client);
  const ws = {
    send(data: string | Uint8Array) {
      sent.push(JSON.parse(String(data)) as Record<string, any>);
    },
    close() {},
  };
  io.ws = ws;
  io.connecting = true;
  io.handleOpen(ws);

  const hello = sent[0]!;
  assert.equal(hello.protocol, 1);
  assert.equal(hello.token, "shared-token");
  assert.deepEqual(hello.codecs, ["json"]);
  assert.equal(hello.requested_role, undefined);
  assert.equal(hello.agent.session, undefined);
});

test("welcome adopts role, features, and a session secret", () => {
  const client = new HubClient({
    hub: "ws://fake-hub:8787",
    token: "cm2_role_token",
    protocol: 2,
    requestedRole: "member",
    machine: "testhost",
    harness: "dsh",
    name: "tester",
    reconnect: false,
    logger: () => {},
  });
  const io = internals(client);
  io.ws = { send() {}, close() {} };
  io.connecting = true;

  const welcome = {
    t: "welcome",
    agent_id: "0192f3a4-1111-7abc-8def-0123456789ab",
    protocol: 2,
    codec: "msgpack",
    role: "leader",
    features: ["rename", "wake", "send_result"],
    session_secret: "issued-1",
    agents: [],
    pending: 0,
  };
  io.handleWelcome(welcome);

  // A locally requested member caps the Hub's leader role.
  assert.equal(client.role, "member");
  assert.deepEqual(client.features, ["rename", "wake", "send_result"]);
  assert.equal(client.sessionSecret, "issued-1");
  assert.equal(client.agentId, "0192f3a4-1111-7abc-8def-0123456789ab");
  client.close();
});

test("a send_result timeout is unknown, never accepted", async () => {
  const client = new HubClient({
    hub: "ws://fake-hub:8787",
    token: "cm2_role_token",
    protocol: 2,
    machine: "testhost",
    harness: "dsh",
    name: "tester",
    reconnect: false,
    sendResultTimeoutMs: 10,
    logger: () => {},
  });
  const io = internals(client);
  io.welcomed = true;
  io.ws = { send() {}, close() {} };

  await assert.rejects(
    client.send({
      to: { kind: "broadcast" },
      kind: "text",
      body: { text: "hello" },
    }),
    (error: unknown) => error instanceof HubError && error.code === "unknown",
  );
  client.close();
});

test("leader-only session control rejects non-leaders before any request", async () => {
  const client = new HubClient({
    hub: "ws://fake-hub:8787",
    token: "cm2_member_token",
    protocol: 2,
    machine: "testhost",
    harness: "dsh",
    name: "tester",
    reconnect: false,
    logger: () => {},
  });
  await assert.rejects(
    client.create({
      machine: "m",
      harness: "dsh",
      cwd: "/work",
      prompt: "hi",
    }),
    (error: unknown) => error instanceof HubError && error.code === "not_leader",
  );
  await assert.rejects(
    client.wake("id:0192f3a4-1111-7abc-8def-0123456789ab"),
    (error: unknown) => error instanceof HubError && error.code === "not_leader",
  );
});
