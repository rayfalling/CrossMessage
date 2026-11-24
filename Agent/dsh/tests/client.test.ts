import assert from "node:assert/strict";
import { test } from "node:test";

import { HubClient, HubError } from "../src/client.js";

interface ClientInternals {
  welcomed: boolean;
  ws: { send(data: string): void; close(code?: number, reason?: string): void };
  handleMessage(ws: unknown, event: { data?: unknown }): void;
}

function internals(client: HubClient): ClientInternals {
  return client as unknown as ClientInternals;
}

/** A HubClient whose transport is stubbed; `welcomed` makes it "ready". */
function stubbedClient(): { client: HubClient; send(ws: ClientInternals, value: unknown): void } {
  const client = new HubClient({
    hub: "ws://fake-hub:8787",
    token: "test-token",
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
