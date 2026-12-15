import { createHmac } from "node:crypto";
import { createServer, type IncomingMessage } from "node:http";
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { afterEach, describe, expect, test } from "vitest";
import { ActionExecutor } from "../src/actions.js";
import { parseDaemonConfigToml, parseTriggerToml } from "../src/config.js";
import { DeliveryManager } from "../src/delivery.js";
import { HintSender } from "../src/hints.js";
import { PollEngine, detectDelta, fetchPoll } from "../src/poll.js";
import { HEM_TOKEN_ENV, SecretError, clearSecretCache, invalidateSecret, resolveSecret, resolveSecretHeaders } from "../src/secrets.js";
import { WebhookServer, signatureMatches } from "../src/webhook.js";
import { installCommandStub, trigger, waitForTerminalJobs, withTempStore } from "./helpers.js";

const FAKE_VALUE = "fake-hem-value-1234";
const ROTATED_VALUE = "fake-hem-rotated-5678";

function fakeHemScript(root: string): string {
  return `#!/bin/sh
echo "$@" >> "${join(root, "hem.log")}"
case "$2" in
  project/apiary-connectors/linear) printf '%s\\n' "$(cat "${join(root, "hem-value")}" 2>/dev/null || echo ${FAKE_VALUE})" ;;
  project/apiary/pending) echo "pending_request_id       req-1"; echo "message                  approval required" ;;
  project/apiary/tombstone) echo "hem-tombstone:2026-12-15" ;;
  project/apiary/race)
    if mkdir "${join(root, "race-first")}" 2>/dev/null; then sleep 0.5; echo ${FAKE_VALUE}; else echo "hem-tombstone:2026-12-15"; fi ;;
  *) echo "not found" >&2; exit 3 ;;
esac
`;
}

async function withFakeHem<T>(fn: (root: string, calls: () => Promise<number>) => Promise<T>): Promise<T> {
  return withTempStore(async (_store, root) => {
    const stub = await installCommandStub(root, "hem", fakeHemScript(root));
    const previous = process.env[HEM_TOKEN_ENV];
    process.env[HEM_TOKEN_ENV] = "fake-token";
    clearSecretCache();
    try {
      return await fn(root, async () => (await readFile(join(root, "hem.log"), "utf8").catch(() => "")).split("\n").filter(Boolean).length);
    } finally {
      stub.restore();
      if (previous === undefined) delete process.env[HEM_TOKEN_ENV];
      else process.env[HEM_TOKEN_ENV] = previous;
      clearSecretCache();
    }
  });
}

afterEach(() => clearSecretCache());

describe("hem: secret refs", () => {
  test("resolves, caches, invalidates and never puts the value in errors", async () => {
    await withFakeHem(async (root, calls) => {
      const ref = "hem:project/apiary-connectors/linear#api_key";
      expect(await resolveSecret(ref)).toBe(FAKE_VALUE);
      expect(await resolveSecret(ref)).toBe(FAKE_VALUE);
      expect(await calls()).toBe(1);
      expect(await readFile(join(root, "hem.log"), "utf8")).toBe("get project/apiary-connectors/linear api_key\n");
      invalidateSecret(ref);
      await resolveSecret(ref);
      expect(await calls()).toBe(2);
    });
  });

  test("refuses without VALHALL_HEM_TOKEN, on pending approval, on tombstones and on bad refs", async () => {
    await withFakeHem(async (_root, calls) => {
      const failures: SecretError[] = [];
      for (const ref of ["hem:project/apiary/pending#k", "hem:project/apiary/tombstone#k", "hem:project/apiary/missing#k", "hem:no-field"]) {
        failures.push(await resolveSecret(ref).then(() => { throw new Error("resolved"); }, (error: SecretError) => error));
      }
      expect(failures.map((error) => error.code)).toEqual(["hem_approval_pending", "hem_tombstoned", "hem_failed", "invalid_ref"]);
      expect(failures.every((error) => !error.message.includes("hem-tombstone:") && error.message.includes(error.ref))).toBe(true);
      const before = await calls();
      await expect(resolveSecret("hem:project/apiary/tombstone#k")).rejects.toMatchObject({ code: "hem_tombstoned" });
      expect(await calls()).toBe(before);
      delete process.env[HEM_TOKEN_ENV];
      clearSecretCache();
      await expect(resolveSecret("hem:project/apiary-connectors/linear#api_key")).rejects.toThrow("hem: VALHALL_HEM_TOKEN is not set");
    });
  });

  test("an invalidated in-flight read cannot overwrite a newer tombstone", async () => {
    await withFakeHem(async () => {
      const ref = "hem:project/apiary/race#k";
      const stale = resolveSecret(ref);
      await new Promise((resolve) => setTimeout(resolve, 150));
      invalidateSecret(ref);
      await expect(resolveSecret(ref)).rejects.toMatchObject({ code: "hem_tombstoned" });
      expect(await stale).toBe(FAKE_VALUE);
      await expect(resolveSecret(ref)).rejects.toMatchObject({ code: "hem_tombstoned" });
    });
  });

  test("http actions never persist a resolved secret from errors or echoed bodies", async () => {
    await withFakeHem(async (root) => {
      await withTempStore(async (store) => {
        let rotating = false;
        let previous = "";
        const server = createServer((request, response) => {
          const auth = request.headers.authorization ?? "";
          response.writeHead(rotating && auth === FAKE_VALUE ? 401 : 500);
          response.end(`you sent ${auth}, before that ${previous}`);
          previous = auth;
        });
        await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
        try {
          const executor = new ActionExecutor(store, { contextTimeoutMs: 1000, commandTimeoutMs: 1000 });
          const url = `http://127.0.0.1:${(server.address() as { port: number }).port}/`;
          const echoed = await executor
            .executeAction({ kind: "http", method: "POST", url, headers: { authorization: "hem:project/apiary-connectors/linear#api_key" } })
            .then(() => "resolved", (error: Error) => error.message);
          expect(echoed).toContain("you sent <redacted>");
          expect(echoed).not.toContain(FAKE_VALUE);
          await writeFile(join(root, "hem-value"), ROTATED_VALUE);
          rotating = true;
          const rotated = await executor
            .executeAction({ kind: "http", method: "POST", url, headers: { authorization: `{{secret:hem:project/apiary-connectors/linear#api_key}}` } })
            .then(() => "resolved", (error: Error) => error.message);
          expect(rotated).toContain("you sent <redacted>, before that <redacted>");
          expect(rotated).not.toContain(FAKE_VALUE);
          expect(rotated).not.toContain(ROTATED_VALUE);
          await writeFile(join(root, "hem-value"), `${FAKE_VALUE}\r\nx-injected: 1`);
          invalidateSecret("hem:project/apiary-connectors/linear#api_key");
          const injected = await executor
            .executeAction({ kind: "http", method: "POST", url, headers: { authorization: "hem:project/apiary-connectors/linear#api_key" } })
            .then(() => "resolved", (error: Error) => error.message);
          expect(injected).toContain("not allowed in a header");
          expect(injected).not.toContain(FAKE_VALUE);
        } finally {
          server.close();
        }
      });
    });
  });

  test("resolves exact refs and {{secret:…}} placeholders in header values only", async () => {
    await withFakeHem(async () => {
      process.env.POLLINATE_TEST_ENV_SECRET = "env-value";
      try {
        const resolved = await resolveSecretHeaders({
          authorization: "hem:project/apiary-connectors/linear#api_key",
          "x-bearer": "Bearer {{secret:hem:project/apiary-connectors/linear#api_key}}",
          "x-env": "env:POLLINATE_TEST_ENV_SECRET",
          plain: "hem-not-a-ref",
        });
        expect(resolved.headers).toEqual({ authorization: FAKE_VALUE, "x-bearer": `Bearer ${FAKE_VALUE}`, "x-env": "env-value", plain: "hem-not-a-ref" });
        expect(resolved.hemRefs).toEqual(["hem:project/apiary-connectors/linear#api_key"]);
      } finally {
        delete process.env.POLLINATE_TEST_ENV_SECRET;
      }
    });
  });

  test("poll HTTP fetch sends a body, resolves hem headers and retries once after 401 with a fresh value", async () => {
    await withFakeHem(async (root) => {
      const seen: Array<{ auth?: string; body: string; method?: string }> = [];
      const server = createServer(async (request, response) => {
        const body = await readAll(request);
        seen.push({ auth: request.headers.authorization, body, method: request.method });
        response.writeHead(request.headers.authorization === `Bearer ${ROTATED_VALUE}` ? 200 : 401);
        response.end(JSON.stringify({ data: { issues: { nodes: [{ id: "a" }] } } }));
      });
      await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
      try {
        const port = (server.address() as { port: number }).port;
        const spec = {
          interval: "5s",
          emit: "per-item" as const,
          items: "$.data.issues.nodes[*]",
          fetch: {
            kind: "http" as const,
            method: "POST",
            url: `http://127.0.0.1:${port}/graphql`,
            headers: { authorization: "Bearer {{secret:hem:project/apiary-connectors/linear#api_key}}" },
            body: '{"query":"{ issues { nodes { id } } }"}',
          },
          cursor: { strategy: "jsonpath" as const, jsonpath: "$.id" },
        };
        await resolveSecret("hem:project/apiary-connectors/linear#api_key");
        await writeFile(join(root, "hem-value"), ROTATED_VALUE);
        const text = await fetchPoll(spec);
        expect(seen).toHaveLength(2);
        expect(seen[0]).toMatchObject({ method: "POST", auth: `Bearer ${FAKE_VALUE}`, body: spec.fetch.body });
        expect(seen[1].auth).toBe(`Bearer ${ROTATED_VALUE}`);
        expect(detectDelta(spec, "linear", text, {}).items).toEqual([{ id: "a" }]);
      } finally {
        server.close();
      }
    });
  });
});

describe("webhook providers", () => {
  const secret = "whsec_fake";
  const raw = Buffer.from('{"id":"evt_1","type":"charge.succeeded"}');
  const hex = (payload: string | Buffer) => createHmac("sha256", secret).update(payload).digest("hex");

  test("Linear and Sentry bare hex signatures", () => {
    expect(signatureMatches(secret, raw, { "linear-signature": hex(raw) })).toBe(true);
    expect(signatureMatches(secret, raw, { "sentry-hook-signature": hex(raw) })).toBe(true);
    expect(signatureMatches(secret, raw, { "linear-signature": hex("other") })).toBe(false);
    expect(signatureMatches(secret, raw, { "sentry-hook-signature": "zz" })).toBe(false);
    expect(signatureMatches(secret, raw, {})).toBe(false);
  });

  test("Stripe t=/v1= signatures with a 300 s tolerance either way and any v1 matching", () => {
    const now = 1_800_000_000_000;
    const t = String(now / 1000);
    const v1 = hex(`${t}.${raw.toString()}`);
    expect(signatureMatches(secret, raw, { "stripe-signature": `t=${t},v1=${"0".repeat(64)},v1=${v1}` }, now)).toBe(true);
    expect(signatureMatches(secret, raw, { "stripe-signature": `t=${t},v1=${v1}` }, now + 301_000)).toBe(false);
    expect(signatureMatches(secret, raw, { "stripe-signature": `t=${t},v1=${v1}` }, now - 301_000)).toBe(false);
    expect(signatureMatches(secret, raw, { "stripe-signature": `t=${t},v0=${v1}` }, now)).toBe(false);
    expect(signatureMatches(secret, raw, { "stripe-signature": `v1=${v1}` }, now)).toBe(false);
  });

  test("deliveryIdPath dedupes Stripe events by body id across a restart", async () => {
    await withTempStore(async (store) => {
      const trig = trigger({
        id: "stripe",
        source: { kind: "webhook", webhook: { path: "stripe", secret, deliveryIdPath: "$.id" } },
        action: { kind: "emit", subject: "stripe", payload: "{{event}}" },
      });
      await store.saveTrigger(trig);
      const post = async (extraHeaders: Record<string, string> = {}) => {
        const executor = new ActionExecutor(store, { contextTimeoutMs: 1000, commandTimeoutMs: 1000 });
        const delivery = new DeliveryManager(store, executor);
        await delivery.init([trig]);
        const server = new WebhookServer(store, delivery, [trig], "127.0.0.1", 0);
        await server.start();
        try {
          const t = String(Math.floor(Date.now() / 1000));
          const response = await fetch(`http://127.0.0.1:${server.address()?.port}/hook/stripe`, {
            method: "POST",
            body: raw,
            headers: { "stripe-signature": `t=${t},v1=${hex(`${t}.${raw.toString()}`)}`, ...extraHeaders },
          });
          const answer = (await response.json()) as { duplicate?: boolean; delivery_id: string };
          await waitForTerminalJobs(store, 1);
          return answer;
        } finally {
          await server.stop();
          await delivery.shutdown();
        }
      };
      const first = await post();
      const second = await post({ "x-github-delivery": "attacker-chosen" });
      expect(first.delivery_id).toBe("stripe:wh:evt_1");
      expect(first.duplicate).toBeUndefined();
      expect(second).toMatchObject({ duplicate: true, delivery_id: "stripe:wh:evt_1" });
      await waitForTerminalJobs(store, 1);
      expect(await store.listJobs()).toHaveLength(1);
    });
  });
});

describe("poll stable delivery ids and cursor after admission", () => {
  test("ids derive from itemIdPath, the jsonpath cursor id, the append offset, else a content hash", () => {
    const base = { interval: "1m", emit: "per-item" as const, fetch: { kind: "command" as const, command: "unused" } };
    const stripe = JSON.stringify({ data: [{ id: "evt_2" }, { id: "evt_1" }] });
    const byCursor = detectDelta({ ...base, items: "$.data[*]", cursor: { strategy: "jsonpath", jsonpath: "$.id" } }, "t", stripe, {});
    expect(byCursor.keys).toEqual(["id:evt_2", "id:evt_1"]);
    expect(detectDelta({ ...base, items: "$.data[*]", cursor: { strategy: "jsonpath", jsonpath: "$.id" } }, "t", stripe, byCursor.cursors).items).toEqual([]);
    const byItemId = detectDelta({ ...base, items: "$.data[*]", itemIdPath: "$.id", cursor: { strategy: "hash" } }, "t", stripe, {});
    expect(byItemId.keys).toEqual(["id:evt_2", "id:evt_1"]);
    const byOffset = detectDelta({ ...base, cursor: { strategy: "append-offset" } }, "t", "OK\nOK\n", { t: 0 });
    expect(byOffset.keys).toEqual(["off:0", "off:3"]);
    const byHash = detectDelta({ ...base, cursor: { strategy: "hash" } }, "t", '[{"a":1}]', {});
    expect(byHash.keys[0]).toMatch(/^h:[0-9a-f]{32}$/);
  });

  test("a re-poll after losing the cursor re-admits nothing twice", async () => {
    await withTempStore(async (store, root) => {
      const source = join(root, "events.json");
      await writeFile(source, JSON.stringify({ data: [{ id: "evt_1" }, { id: "evt_2" }] }));
      const trig = trigger({
        id: "stripe-poll",
        source: {
          kind: "poll",
          poll: { interval: "1h", emit: "per-item", items: "$.data[*]", fetch: { kind: "file", path: source }, cursor: { strategy: "jsonpath", jsonpath: "$.id" } },
        },
        action: { kind: "emit", subject: "stripe", payload: "{{event}}" },
      });
      const run = async () => {
        const delivery = new DeliveryManager(store, new ActionExecutor(store, { contextTimeoutMs: 1000, commandTimeoutMs: 1000 }));
        await delivery.init([trig]);
        const poll = new PollEngine(store, delivery, [trig]);
        try {
          const count = await poll.pollNow(trig);
          await waitForTerminalJobs(store, 2);
          return count;
        } finally {
          await poll.stop();
          await delivery.shutdown();
        }
      };
      expect(await run()).toBe(2);
      await store.writeCursorState({});
      await run();
      const jobs = await store.listJobs();
      expect(jobs.map((job) => job.deliveryId).sort()).toEqual(["stripe-poll:poll:id:evt_1", "stripe-poll:poll:id:evt_2"]);
      const duplicates = (await store.readLedger()).filter((line) => line.includes("pollinate.delivery.duplicate"));
      expect(duplicates).toHaveLength(2);
    });
  });
});

describe("hints", () => {
  test("config parses [hints] in both key styles", () => {
    expect(parseDaemonConfigToml('[hints]\nurl = "http://127.0.0.1:9/h"\nbearer = "hem:project/apiary/hints#bearer"\n').hints).toEqual({
      url: "http://127.0.0.1:9/h",
      bearer: "hem:project/apiary/hints#bearer",
    });
    const parsed = parseTriggerToml('[trigger]\nid = "s"\n[trigger.source]\nkind = "webhook"\n[trigger.source.webhook]\npath = "s"\ndelivery_id_path = "$.id"\n[trigger.action]\nkind = "emit"\nsubject = "x"\n');
    expect(parsed.source).toMatchObject({ webhook: { deliveryIdPath: "$.id" } });
  });

  test("posts job terminal and emit hints with bearer and cursor, caps emit payloads, ledgers failures without the bearer", async () => {
    await withTempStore(async (store) => {
      const received: Array<{ auth?: string; body: Record<string, unknown> }> = [];
      const server = createServer(async (request, response) => {
        received.push({ auth: request.headers.authorization, body: JSON.parse(await readAll(request)) as Record<string, unknown> });
        response.writeHead(204);
        response.end();
      });
      await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
      process.env.POLLINATE_TEST_HINT_BEARER = "fake-bearer-value";
      try {
        const port = (server.address() as { port: number }).port;
        const hints = new HintSender(store, { url: `http://127.0.0.1:${port}/hints`, bearer: "env:POLLINATE_TEST_HINT_BEARER" });
        const executor = new ActionExecutor(store, { contextTimeoutMs: 1000, commandTimeoutMs: 1000 });
        store.onJobTerminal = (job, cursor) => hints.jobTerminal(job, cursor);
        executor.onEmit = (notice) => hints.emitted(notice);
        const trig = trigger({ id: "emitter", action: { kind: "emit", subject: "conn.test.ping", payload: '{"n":1}' } });
        const big = trigger({ id: "big", action: { kind: "emit", subject: "conn.test.big", payload: JSON.stringify({ blob: "x".repeat(20_000) }) } });
        const delivery = new DeliveryManager(store, executor);
        await delivery.init([trig, big]);
        await delivery.handle(trig, { triggerId: trig.id, source: "manual", payload: {}, receivedAt: new Date().toISOString() });
        await delivery.handle(big, { triggerId: big.id, source: "manual", payload: {}, receivedAt: new Date().toISOString() });
        await waitForTerminalJobs(store, 2);
        await hints.drain();
        await delivery.shutdown();
        const byKind = (kind: string) => received.filter((hint) => hint.body.kind === kind);
        expect(byKind("job")).toHaveLength(2);
        expect(byKind("job")[0].body).toMatchObject({ status: "completed", cursor: expect.stringMatching(/^\d+-\d+$/), deliveryId: expect.any(String) });
        expect(byKind("emit").map((hint) => hint.body)).toEqual([
          expect.objectContaining({ triggerId: "emitter", subject: "conn.test.ping", payload: { n: 1 }, jobId: expect.any(String) }),
          expect.objectContaining({ triggerId: "big", subject: "conn.test.big", truncated: true }),
        ]);
        expect(byKind("emit")[1].body.payload).toBeUndefined();
        expect(received.every((hint) => hint.auth === "Bearer fake-bearer-value")).toBe(true);

        const dead = new HintSender(store, { url: "http://127.0.0.1:9/nowhere", bearer: "env:POLLINATE_TEST_HINT_BEARER" });
        for (let index = 0; index < 10; index += 1) dead.emitted({ subject: "x", payload: null, cursor: "0-0" });
        await dead.drain();
        const ledger = (await store.readLedger()).join("\n");
        expect(ledger).toContain("pollinate.hint.failed");
        expect(ledger).toContain("pollinate.hint.dropped");
        expect(ledger).not.toContain("fake-bearer-value");
      } finally {
        delete process.env.POLLINATE_TEST_HINT_BEARER;
        server.close();
      }
    });
  });
});

function readAll(request: IncomingMessage): Promise<string> {
  return new Promise((resolve) => {
    const chunks: Buffer[] = [];
    request.on("data", (chunk: Buffer) => chunks.push(chunk));
    request.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
  });
}
