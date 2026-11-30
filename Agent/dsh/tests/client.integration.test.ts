/**
 * Integration tests against a real `cm-hub` binary.
 *
 * The tests start the hub on a free loopback port with a temporary data
 * directory and a random token, then exercise direct replay/ack, room cursor
 * replay, and the HTTP file plane with sha256 verification.
 *
 * Set `CM_HUB_BIN` to override the binary path. When no binary is found the
 * whole suite is skipped.
 */

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { after, before, describe, it } from "node:test";
import { fileURLToPath } from "node:url";

import { HubClient, HubError } from "../src/client.js";
import type { HubClientOptions } from "../src/client.js";
import type { AckFrame, Envelope, WelcomeFrame } from "../src/types.js";

function findHubBinary(): string | null {
  const override = process.env.CM_HUB_BIN;
  if (override && override.trim().length > 0) {
    return existsSync(override) ? override : null;
  }
  const here = dirname(fileURLToPath(import.meta.url));
  const repoRoot = resolve(here, "../../../..");
  for (const candidate of [
    join(repoRoot, "Hub", "target", "debug", "cm-hub.exe"),
    join(repoRoot, "Hub", "target", "debug", "cm-hub"),
  ]) {
    if (existsSync(candidate)) return candidate;
  }
  return null;
}

const hubBinary = findHubBinary();
const skip =
  hubBinary === null
    ? "cm-hub binary not found (build Hub/ or set CM_HUB_BIN)"
    : false;

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.unref();
    server.on("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      if (address && typeof address === "object") {
        const port = address.port;
        server.close(() => resolve(port));
      } else {
        server.close();
        reject(new Error("could not allocate a loopback port"));
      }
    });
  });
}

async function waitFor<T>(
  probe: () => T | undefined | false,
  what: string,
  timeoutMs = 8_000,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = probe();
    if (value !== undefined && value !== false) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await delay(25);
  }
}

function textOf(envelope: Envelope): string | undefined {
  return envelope.body && "text" in envelope.body
    ? envelope.body.text
    : undefined;
}

describe("CrossMessage hub integration", { skip, timeout: 60_000 }, () => {
  let port = 0;
  let token = "";
  let dataDir = "";
  let hub: ReturnType<typeof spawn> | null = null;
  let hubOutput = "";
  const clients: HubClient[] = [];

  async function waitForHealth(): Promise<void> {
    const deadline = Date.now() + 15_000;
    let lastError: unknown = null;
    while (Date.now() < deadline) {
      if (hub && hub.exitCode !== null) {
        throw new Error(
          `cm-hub exited with code ${hub.exitCode}: ${hubOutput}`,
        );
      }
      try {
        const response = await fetch(`http://127.0.0.1:${port}/health`);
        if (response.ok) return;
        lastError = new Error(`health returned HTTP ${response.status}`);
      } catch (error) {
        lastError = error;
      }
      await delay(100);
    }
    throw new Error(
      `cm-hub did not become healthy on port ${port}: ${String(lastError)}\n${hubOutput}`,
    );
  }

  function makeClient(
    name: string,
    options: Partial<HubClientOptions> = {},
  ): HubClient {
    const client = new HubClient({
      hub: `ws://127.0.0.1:${port}`,
      token,
      machine: "testhost",
      harness: "dsh",
      name,
      cwd: process.cwd(),
      // The Hub implements the v2 trust-model revision; protocol 2 with the
      // shared token exercises the real role/session and msgpack paths.
      protocol: 2,
      pingIntervalMs: 1_000,
      connectTimeoutMs: 10_000,
      requestTimeoutMs: 5_000,
      reconnect: false,
      logger: () => {},
      ...options,
    });
    clients.push(client);
    return client;
  }

  before(async () => {
    port = await freePort();
    token = randomBytes(32).toString("hex");
    dataDir = await mkdtemp(join(tmpdir(), "cm-dsh-integration-"));

    hub = spawn(
      hubBinary!,
      [
        "--bind",
        `127.0.0.1:${port}`,
        "--data-dir",
        dataDir,
        "--token",
        token,
      ],
      { stdio: ["ignore", "pipe", "pipe"], windowsHide: true },
    );
    hub.stdout?.on("data", (chunk: Buffer) => {
      hubOutput = (hubOutput + chunk.toString()).slice(-8_000);
    });
    hub.stderr?.on("data", (chunk: Buffer) => {
      hubOutput = (hubOutput + chunk.toString()).slice(-8_000);
    });
    hub.on("error", (error) => {
      hubOutput += `\nspawn error: ${error.message}`;
    });

    await waitForHealth();
  });

  after(async () => {
    for (const client of clients) {
      try {
        client.close();
      } catch {
        // Ignore.
      }
    }
    if (hub) {
      hub.kill();
      await delay(250);
    }
    if (dataDir) {
      await rm(dataDir, { recursive: true, force: true });
    }
  });

  it("delivers direct messages at-least-once and stops replay after ack", async () => {
    const bMessages: Envelope[] = [];
    const bAcks: AckFrame[] = [];
    const a = makeClient("direct-a");
    const b = makeClient("direct-b", {
      onMessage: (message) => bMessages.push(message),
      onAck: (frame) => bAcks.push(frame),
    });
    await a.connect();
    await b.connect();

    a.send({
      to: { kind: "agent", name: "testhost/dsh/direct-b" },
      kind: "text",
      body: { text: "hello direct" },
      ack_required: true,
    });

    const first = await waitFor(
      () => bMessages.find((message) => textOf(message) === "hello direct"),
      "direct message",
    );
    assert.equal(first.from, "testhost/dsh/direct-a");
    assert.equal(first.to.kind, "agent");
    assert.equal(first.ack_required, true);

    b.ack([first.id]);
    await waitFor(
      () => bAcks.find((frame) => frame.ids.includes(first.id)),
      "ack confirmation",
    );

    b.close();
    const afterAck: Envelope[] = [];
    const b2 = makeClient("direct-b", {
      onMessage: (message) => afterAck.push(message),
    });
    const welcome2 = (await b2.connect()) as WelcomeFrame;
    assert.equal(welcome2.pending, 0);
    await delay(300);
    assert.equal(afterAck.length, 0);

    a.send({
      to: { kind: "agent", name: "testhost/dsh/direct-b" },
      kind: "text",
      body: { text: "unacked direct" },
      ack_required: true,
    });
    const second = await waitFor(
      () => afterAck.find((message) => textOf(message) === "unacked direct"),
      "second direct message",
    );
    b2.close();

    const replay: Envelope[] = [];
    const b3Acks: AckFrame[] = [];
    const b3 = makeClient("direct-b", {
      onMessage: (message) => replay.push(message),
      onAck: (frame) => b3Acks.push(frame),
    });
    const welcome3 = (await b3.connect()) as WelcomeFrame;
    assert.ok(welcome3.pending >= 1);

    const replayed = await waitFor(
      () => replay.find((message) => message.id === second.id),
      "replayed direct message",
    );
    assert.equal(replayed.from, "testhost/dsh/direct-a");
    b3.ack([replayed.id]);
    await waitFor(
      () => b3Acks.find((frame) => frame.ids.includes(replayed.id)),
      "replay ack confirmation",
    );

    b3.close();
    a.close();
  });

  it("replays unacknowledged room messages and advances room cursors on ack", async () => {
    const room = `build-${randomBytes(4).toString("hex")}`;
    const bMessages: Envelope[] = [];
    const bAcks: AckFrame[] = [];
    const a = makeClient("room-a");
    const b = makeClient("room-b", {
      onMessage: (message) => bMessages.push(message),
      onAck: (frame) => bAcks.push(frame),
    });
    await a.connect();
    await b.connect();
    await a.room("join", room);
    await b.room("join", room);

    a.send({
      to: { kind: "room", name: room },
      kind: "text",
      body: { text: "room notice" },
      // The hub forces ack_required: true for room messages.
      ack_required: false,
    });

    const first = await waitFor(
      () => bMessages.find((message) => textOf(message) === "room notice"),
      "room message",
    );
    assert.equal(first.to.kind, "room");
    assert.equal(first.ack_required, true);

    b.ack([], [{ name: room, seq: first.seq }]);
    await waitFor(
      () =>
        bAcks.find((frame) =>
          frame.rooms.some((cursor) => cursor.name === room && cursor.seq >= first.seq),
        ),
      "room ack confirmation",
    );

    b.close();
    const afterAck: Envelope[] = [];
    const b2 = makeClient("room-b", {
      onMessage: (message) => afterAck.push(message),
    });
    const welcome2 = (await b2.connect()) as WelcomeFrame;
    assert.equal(welcome2.pending, 0);
    await delay(300);
    assert.equal(afterAck.length, 0);

    a.send({
      to: { kind: "room", name: room },
      kind: "text",
      body: { text: "room follow-up" },
      ack_required: true,
    });
    const second = await waitFor(
      () => afterAck.find((message) => textOf(message) === "room follow-up"),
      "room follow-up message",
    );
    b2.close();

    const replay: Envelope[] = [];
    const b3Acks: AckFrame[] = [];
    const b3 = makeClient("room-b", {
      onMessage: (message) => replay.push(message),
      onAck: (frame) => b3Acks.push(frame),
    });
    const welcome3 = (await b3.connect()) as WelcomeFrame;
    assert.ok(welcome3.pending >= 1);
    const replayed = await waitFor(
      () => replay.find((message) => message.id === second.id),
      "replayed room message",
    );
    assert.equal(replayed.seq, second.seq);

    b3.ack([], [{ name: room, seq: replayed.seq }]);
    await waitFor(
      () => b3Acks.find((frame) => frame.rooms.some((cursor) => cursor.name === room)),
      "room replay ack confirmation",
    );
    b3.close();

    const finalReplay: Envelope[] = [];
    const b4 = makeClient("room-b", {
      onMessage: (message) => finalReplay.push(message),
    });
    const welcome4 = (await b4.connect()) as WelcomeFrame;
    assert.equal(welcome4.pending, 0);
    await delay(300);
    assert.equal(finalReplay.length, 0);

    b4.close();
    a.close();
  });

  it("uploads and downloads files with sha256 verification", async () => {
    const workDir = await mkdtemp(join(tmpdir(), "cm-dsh-files-"));
    try {
      const bytes = randomBytes(4096);
      const expectedSha = createHash("sha256").update(bytes).digest("hex");
      const sourcePath = join(workDir, "payload.bin");
      await writeFile(sourcePath, bytes);

      const bMessages: Envelope[] = [];
      const a = makeClient("file-a");
      const b = makeClient("file-b", {
        onMessage: (message) => bMessages.push(message),
      });
      await a.connect();
      await b.connect();

      const meta = await a.uploadFile(sourcePath);
      assert.equal(meta.file_id, expectedSha);
      assert.equal(meta.sha256, expectedSha);
      assert.equal(meta.size, bytes.length);
      assert.equal(meta.name, "payload.bin");

      a.send({
        to: { kind: "agent", name: "testhost/dsh/file-b" },
        kind: "file",
        body: {
          file_id: meta.file_id,
          name: meta.name,
          size: meta.size,
          sha256: meta.sha256,
        },
        ack_required: true,
      });

      const received = await waitFor(
        () => bMessages.find((message) => message.kind === "file"),
        "file envelope",
      );
      assert.ok("file_id" in received.body);
      if (!("file_id" in received.body)) throw new Error("expected a file body");
      assert.equal(received.body.file_id, expectedSha);

      const outPath = join(workDir, "out.bin");
      const result = await b.downloadFile(received.body.file_id, outPath);
      assert.equal(result.sha256, expectedSha);
      assert.equal(result.size, bytes.length);
      assert.deepEqual(await readFile(outPath), bytes);

      b.ack([received.id]);

      const missingPath = join(workDir, "missing.bin");
      await assert.rejects(
        b.downloadFile("0".repeat(64), missingPath),
        (error: unknown) =>
          error instanceof HubError && error.code === "not_found",
      );
      assert.equal(existsSync(missingPath), false);

      a.close();
      b.close();
    } finally {
      await rm(workDir, { recursive: true, force: true });
    }
  });

  it("reconnect() forces a fresh handshake even with automatic reconnect disabled", async () => {
    let connections = 0;
    const client = makeClient("reconnect-x", {
      reconnect: false,
      onConnectionChange: (connected) => {
        if (connected) connections += 1;
      },
    });

    const welcome = (await client.connect()) as WelcomeFrame;
    assert.equal(connections, 1);

    client.reconnect();
    await waitFor(
      () => client.ready && connections >= 2,
      "forced reconnect welcome",
      8_000,
    );
    assert.equal(client.agentId, welcome.agent_id);
    client.close();
  });

  it("rejects HTTP requests with a wrong bearer token", async () => {
    const wrongToken = randomBytes(16).toString("hex");
    const response = await fetch(`http://127.0.0.1:${port}/api/agents`, {
      headers: { Authorization: `Bearer ${wrongToken}` },
    });
    assert.equal(response.status, 401);
    const body = (await response.json()) as { error?: { code?: string } };
    assert.equal(body.error?.code, "unauthorized");
  });
});
