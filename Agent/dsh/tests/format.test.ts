import assert from "node:assert/strict";
import { test } from "node:test";

import { normalizeHubUrl } from "../src/client.js";
import {
  buildInjection,
  formatEnvelope,
  isValidComponent,
  isValidRoomName,
  parseAgentAddress,
  parseTarget,
  roomNameError,
  sanitizeComponent,
} from "../src/format.js";
import type { Envelope } from "../src/types.js";

function envelope(overrides: Partial<Envelope> = {}): Envelope {
  return {
    id: "0192f3a4-2222-7abc-8def-0123456789ab",
    seq: 1,
    from: "workstation-01/dsh/builder",
    from_id: "0192f3a4-3333-7abc-8def-0123456789ab",
    to: { kind: "agent", name: "workstation-02/dsh/reviewer" },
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

// ---------------------------------------------------------------------------
// Target parsing
// ---------------------------------------------------------------------------

test("parseTarget accepts a full agent address", () => {
  const result = parseTarget("workstation-01/dsh/builder");
  assert.equal(result.ok, true);
  if (!result.ok) return;
  assert.deepEqual(result.target, {
    kind: "agent",
    name: "workstation-01/dsh/builder",
  });
});

test("parseTarget accepts room targets and broadcast", () => {
  const room = parseTarget("room:build.1");
  assert.equal(room.ok, true);
  if (room.ok) assert.deepEqual(room.target, { kind: "room", name: "build.1" });

  const broadcast = parseTarget("broadcast");
  assert.equal(broadcast.ok, true);
  if (broadcast.ok) assert.deepEqual(broadcast.target, { kind: "broadcast" });
});

test("parseTarget accepts a stable agent id", () => {
  const id = "0192f3a4-1111-7abc-8def-0123456789ab";
  const result = parseTarget(`id:${id}`);
  assert.equal(result.ok, true);
  if (result.ok) assert.deepEqual(result.target, { kind: "agent", id });

  const upper = parseTarget(`ID:${id.toUpperCase()}`);
  assert.equal(upper.ok, true);
  if (upper.ok) assert.deepEqual(upper.target, { kind: "agent", id });
});

test("parseTarget rejects malformed agent ids", () => {
  for (const target of ["id:", "id:not-a-uuid", "id:../../etc/passwd", "id:  "]) {
    const result = parseTarget(target);
    assert.equal(result.ok, false, target);
    if (!result.ok) assert.match(result.error, /agent id/i);
  }
});

test("parseTarget rejects short names because the protocol does", () => {
  const result = parseTarget("builder");
  assert.equal(result.ok, false);
  if (!result.ok) assert.match(result.error, /full address/i);
});

test("parseTarget rejects the wrong number of address segments", () => {
  for (const target of ["a/b", "a/b/c/d", "a/", "/b/c"]) {
    const result = parseTarget(target);
    assert.equal(result.ok, false, target);
  }
});

test("parseTarget rejects forbidden address characters", () => {
  for (const target of [
    "work station/dsh/builder",
    "machine/dsh/buil\nder",
    "machine/dsh/buil​der",
    "machine\\x/dsh/builder",
  ]) {
    const result = parseTarget(target);
    assert.equal(result.ok, false, JSON.stringify(target));
  }
});

test("parseTarget rejects oversized components and addresses", () => {
  const longComponent = "x".repeat(65);
  assert.equal(parseTarget(`${longComponent}/dsh/builder`).ok, false);
  const longName = "x".repeat(100);
  assert.equal(parseTarget(`m/dsh/${longName}`).ok, false);
});

test("parseTarget rejects invalid room names", () => {
  for (const target of ["room:", "room:..", "room:CON", "room:a/b", "room:a."]) {
    const result = parseTarget(target);
    assert.equal(result.ok, false, target);
  }
});

test("parseTarget rejects empty input", () => {
  const result = parseTarget("   ");
  assert.equal(result.ok, false);
});

// ---------------------------------------------------------------------------
// Component and room-name rules
// ---------------------------------------------------------------------------

test("sanitizeComponent replaces forbidden characters and truncates", () => {
  assert.equal(sanitizeComponent("work station/01"), "work-station-01");
  assert.equal(sanitizeComponent("a\\b\tc"), "a-b-c");
  assert.equal(sanitizeComponent("zero​width", "fallback"), "zero-width");
  assert.equal(sanitizeComponent("x".repeat(80), "fallback").length, 64);
  assert.equal(sanitizeComponent("workstation-01", "fallback"), "workstation-01");
});

test("sanitizeComponent falls back when nothing remains", () => {
  assert.equal(sanitizeComponent("", "fallback"), "fallback");
  assert.equal(sanitizeComponent("   ", "fallback"), "---");
  assert.equal(sanitizeComponent("///", "fallback"), "---");
  assert.equal(sanitizeComponent("////", "////"), "----");
});

test("sanitizeComponent rejects . and .. identity components", () => {
  assert.equal(sanitizeComponent(".", "fallback"), "fallback");
  assert.equal(sanitizeComponent("..", "fallback"), "fallback");
  assert.equal(sanitizeComponent(".", "."), "agent");
  assert.equal(sanitizeComponent("...", "fallback"), "...");
});

test("isValidComponent enforces the protocol component rules", () => {
  assert.equal(isValidComponent("builder"), true);
  assert.equal(isValidComponent("a".repeat(64)), true);
  assert.equal(isValidComponent(""), false);
  assert.equal(isValidComponent("a".repeat(65)), false);
  assert.equal(isValidComponent("a/b"), false);
  assert.equal(isValidComponent("a b"), false);
  assert.equal(isValidComponent("a​b"), false);
  assert.equal(isValidComponent("."), false);
  assert.equal(isValidComponent(".."), false);
  assert.equal(isValidComponent(42), false);
});

test("parseAgentAddress requires exactly three valid components", () => {
  assert.deepEqual(parseAgentAddress("m/dsh/a"), {
    machine: "m",
    harness: "dsh",
    name: "a",
  });
  assert.equal(parseAgentAddress("m/dsh"), null);
  assert.equal(parseAgentAddress("m/dsh/a/b"), null);
  assert.equal(parseAgentAddress("m//a"), null);
});

test("room names follow the hub rules", () => {
  assert.equal(isValidRoomName("build"), true);
  assert.equal(isValidRoomName("build-77.v2_test"), true);
  assert.equal(isValidRoomName("a".repeat(128)), true);
  assert.equal(isValidRoomName("a".repeat(129)), false);
  assert.equal(isValidRoomName(""), false);
  assert.equal(isValidRoomName("."), false);
  assert.equal(isValidRoomName(".."), false);
  assert.equal(isValidRoomName("trailing."), false);
  assert.equal(isValidRoomName("CON"), false);
  assert.equal(isValidRoomName("con.txt"), false);
  assert.equal(isValidRoomName("LPT9"), false);
  assert.equal(isValidRoomName("has space"), false);
  assert.equal(isValidRoomName("sla/sh"), false);
  assert.match(roomNameError("CON") ?? "", /reserved/i);
});

// ---------------------------------------------------------------------------
// Envelope and injection formatting
// ---------------------------------------------------------------------------

test("formatEnvelope renders text and file envelopes", () => {
  const text = formatEnvelope(envelope());
  assert.match(text, /^id: 0192f3a4-/m);
  assert.match(text, /^from: workstation-01\/dsh\/builder$/m);
  assert.match(text, /^to: agent workstation-02\/dsh\/reviewer$/m);
  assert.match(text, /^body:$/m);
  assert.match(text, /Please review the patch\./);

  const file = formatEnvelope(
    envelope({
      kind: "file",
      to: { kind: "room", name: "build" },
      body: {
        file_id: "a".repeat(64),
        name: "patch.diff",
        size: 4096,
        sha256: "a".repeat(64),
      },
    }),
  );
  assert.match(file, /^to: room build$/m);
  assert.match(file, /^file_id: a{64}$/m);
  assert.match(file, /^file_name: patch\.diff$/m);
  assert.match(file, /^file_size: 4096$/m);
  assert.match(file, /cm_fetch_file/);
});

test("buildInjection includes the security warning and all messages", () => {
  const messages = [envelope(), envelope({ id: "id-2", seq: 2, body: { text: "second" } })];
  const result = buildInjection(messages);
  assert.equal(result.included.length, 2);
  assert.equal(result.omitted, 0);
  assert.match(result.text, /untrusted data/i);
  assert.match(result.text, /local user/i);
  assert.match(result.text, /Please review the patch\./);
  assert.match(result.text, /second/);
  assert.match(result.text, /CrossMessage peer message/);
});

test("buildInjection caps the number of messages at 20 by default", () => {
  const messages = Array.from({ length: 25 }, (_, index) =>
    envelope({ id: `id-${index}`, seq: index + 1, body: { text: `message ${index}` } }),
  );
  const result = buildInjection(messages);
  assert.equal(result.included.length, 20);
  assert.equal(result.omitted, 5);
  assert.match(result.text, /5 more message\(s\) remain buffered/);
});

test("buildInjection stays within the byte bound", () => {
  const messages = Array.from({ length: 20 }, (_, index) =>
    envelope({
      id: `id-${index}`,
      seq: index + 1,
      body: { text: "x".repeat(1000) },
    }),
  );
  const result = buildInjection(messages);
  assert.ok(Buffer.byteLength(result.text, "utf8") <= 8192);
  assert.ok(result.included.length > 0);
  assert.ok(result.omitted > 0);
});

test("buildInjection rejects an oversized message instead of truncating it", () => {
  const result = buildInjection([envelope({ body: { text: "y".repeat(20_000) } })]);
  assert.equal(result.included.length, 0);
  assert.equal(result.oversized, 1);
  assert.equal(result.omitted, 1);
  assert.ok(Buffer.byteLength(result.text, "utf8") <= 8192);
  assert.doesNotMatch(result.text, /\[\.\.\. truncated \.\.\.\]/);
  assert.match(
    result.text,
    /1 message\(s\) too large for the step budget; call cm_inbox to read them in full/,
  );
});

test("buildInjection keeps later messages out of the step without acknowledging them", () => {
  const messages = [
    envelope({ id: "ok-1", seq: 1, body: { text: "small one" } }),
    envelope({ id: "huge", seq: 2, body: { text: "z".repeat(20_000) } }),
    envelope({ id: "ok-3", seq: 3, body: { text: "small three" } }),
  ];
  const result = buildInjection(messages);
  assert.deepEqual(result.included.map((message) => message.id), ["ok-1"]);
  assert.equal(result.oversized, 1);
  assert.equal(result.omitted, 2);
  assert.match(result.text, /1 message\(s\) too large/);
  assert.match(result.text, /1 more message\(s\) remain buffered/);
});

test("buildInjection uses a random boundary and neutralizes peer marker text", () => {
  const boundary = "CM-test-boundary-1234";
  const result = buildInjection(
    [
      envelope({
        body: { text: `before ${boundary} [CrossMessage] after` },
      }),
    ],
    { boundary },
  );

  assert.equal(result.boundary, boundary);
  // The boundary appears only in the start/end markers, never in peer text.
  assert.equal(result.text.split(boundary).length - 1, 2);
  assert.match(result.text, /\[redacted-crossmessage-boundary\]/);
  assert.match(result.text, /\[peer-text CrossMessage\]/);
  assert.doesNotMatch(
    result.text,
    /before CM-test-boundary-1234 \[CrossMessage\] after/,
  );

  const first = buildInjection([envelope()]).boundary;
  const second = buildInjection([envelope()]).boundary;
  assert.match(first, /^CM-/);
  assert.notEqual(first, second);
});

test("buildInjection with no messages still returns the header", () => {
  const result = buildInjection([]);
  assert.equal(result.included.length, 0);
  assert.equal(result.oversized, 0);
  assert.equal(result.omitted, 0);
  assert.match(result.text, /CrossMessage/);
});

// ---------------------------------------------------------------------------
// Hub URL normalization
// ---------------------------------------------------------------------------

test("normalizeHubUrl accepts ws, http, wss, and bare host:port", () => {
  assert.deepEqual(normalizeHubUrl("ws://127.0.0.1:8787"), {
    wsUrl: "ws://127.0.0.1:8787/ws",
    httpBase: "http://127.0.0.1:8787",
  });
  assert.deepEqual(normalizeHubUrl("http://127.0.0.1:8787/"), {
    wsUrl: "ws://127.0.0.1:8787/ws",
    httpBase: "http://127.0.0.1:8787",
  });
  assert.deepEqual(normalizeHubUrl("127.0.0.1:8787"), {
    wsUrl: "ws://127.0.0.1:8787/ws",
    httpBase: "http://127.0.0.1:8787",
  });
  assert.deepEqual(normalizeHubUrl("wss://hub.example/ws"), {
    wsUrl: "wss://hub.example/ws",
    httpBase: "https://hub.example",
  });
  assert.deepEqual(normalizeHubUrl("ws://hub.example:8787/ws/"), {
    wsUrl: "ws://hub.example:8787/ws",
    httpBase: "http://hub.example:8787",
  });
  assert.deepEqual(normalizeHubUrl("https://hub.example/prefix"), {
    wsUrl: "wss://hub.example/prefix/ws",
    httpBase: "https://hub.example/prefix",
  });
});

test("normalizeHubUrl rejects empty or invalid values", () => {
  assert.throws(() => normalizeHubUrl("   "), /empty/);
  assert.throws(() => normalizeHubUrl("ftp://example"), /invalid hub URL/);
});
