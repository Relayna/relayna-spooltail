import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { once } from "node:events";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { spawn } from "node:child_process";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { SpooltailClient, SpooltailError, replay } from "@relayna/spooltail";

const event = (id, status = "running") => ({ task_id: "T/新 #", event_id: id, status });
const collect = async (iter) => {
  const results = [];
  for await (const v of iter) results.push(v);
  return results;
};

test(
  "real broker paginates, resumes, fences leases and accepts durable task controls",
  { timeout: 20000 },
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), "spooltail-ts-"));
    const access = join(root, "access.json");
    const token = "operator".repeat(5);
    await writeFile(
      access,
      JSON.stringify({ tenant: "test", operator: token, worker: "w".repeat(36) }),
    );
    const env = Object.fromEntries(
      Object.entries(process.env).filter(([k]) => !k.startsWith("SPOOLTAIL_")),
    );
    const broker = spawn(
      process.env.SPOOLTAIL_TEST_BROKER ||
        fileURLToPath(new URL("../../target/release/spooltail", import.meta.url)),
      [],
      {
        env: {
          ...env,
          SPOOLTAIL_LISTEN: "127.0.0.1:0",
          SPOOLTAIL_DATA: join(root, "data"),
          SPOOLTAIL_ACCESS_FILE: access,
        },
        stdio: ["ignore", "pipe", "inherit"],
      },
    );
    t.after(async () => {
      if (broker.kill()) await once(broker, "exit");
      await rm(root, { recursive: true, force: true });
    });
    const lines = createInterface({ input: broker.stdout });
    const [line] = await Promise.race([once(lines, "line"), once(broker, "exit")]);
    assert.match(line, /^Listening 127\.0\.0\.1:/);
    const url = "http://" + line.split(" ")[1];
    const c = new SpooltailClient(url, { token });
    const task = event("a").task_id;
    await assert.rejects(new SpooltailClient(url).latest("status", task), { status: 401 });
    assert.equal(await c.latest("status", task), null);
    for (let i = 1; i <= 67; i++) await c.publish("status", event("e" + i));
    const history = await collect(c.records("status", task));
    assert.equal(history.length, 67);
    assert.equal(history.at(-1).event.event_id, "e67");
    const gap = (e) =>
      e instanceof SpooltailError && e.code === "cursor_gap" && e.earliestEventId === "e1";
    await assert.rejects(c.history("status", task, { after: "absent" }), gap);
    await assert.rejects(collect(c.watch("status", task, { after: "absent" })), gap);
    const live = c.watch("status", task, { after: "e66" });
    assert.equal((await live.next()).value.event_id, "e67");
    await c.publish("work", event("submit"));
    const old = await c.claim("work", "workers");
    await c.settle(old, { action: "retry" });
    const lease = await c.claim("work", "workers", { waitMs: 1000 });
    await assert.rejects(c.settle(old, { action: "ack" }), { code: "stale_lease" });
    await c.settle(lease, { action: "renew", delay_ms: 30000 });
    const done = event("done", "completed");
    const receipt = await c.complete(lease, "status", done);
    assert.deepEqual(await c.complete(lease, "status", done), receipt);
    assert.deepEqual(await collect(live), [done]);
    assert.deepEqual(await collect(c.watch("status", task, { after: "done" })), []);
    assert.equal(await c.claim("work", "workers"), null);
    const first = await c.next("work", "audit");
    assert.equal(first.event.event_id, "submit");
    await c.commit("work", "audit", first.offset);
    assert.equal(await c.next("work", "audit"), null);
    await c.publish("sealed.tasks", { task_id: "seal", event_id: "start" });
    const active = await c.claim("sealed.tasks", "work");
    const seal = await c.sealFeedback(active, "sealed.status", "sealed.feedback");
    await c.complete(
      active,
      "sealed.status",
      { task_id: "seal", event_id: "last", status: "completed" },
      seal,
    );
    await c.submit("reports", task, "v1", { month: 5 });
    await c.callback("reports", task, "c", "ready", 3);
    await c.decide("reports", task, "vote", "q", true);
    await c.cancel("reports", task);
    assert.equal((await c.latest("reports.tasks", task)).event.request.month, 5);
    const feedback = await c.history("reports.feedback", task);
    assert.equal(feedback[0].event.payload.input, 3);
    assert.equal(feedback[1].event.payload.input.approved, true);
    assert.equal((await c.latest("reports.cancel", task)).event.event_id, "cancel");
  },
);

test("UTF-8 SSE resumes at the last full frame and stops at terminal", async () => {
  const requests = [];
  const client = new SpooltailClient("https://example.org/prefix/", {
    fetch: async (url, opts) => {
      requests.push(url);
      assert.equal(opts.redirect, "error");
      if (url.endsWith("/latest"))
        return Response.json({ event: event("done", "completed"), offset: 2 });
      const first = requests.length === 1;
      const frame = first ? event("先+ &") : event("done", "completed");
      const bytes = new TextEncoder().encode(
        ": ping\r\n\r\nevent: status\r\ndata: " +
          JSON.stringify(frame) +
          "\r\n\r\nevent: status\ndata: {",
      );
      return new Response(
        new ReadableStream({
          start(controller) {
            for (const b of bytes) controller.enqueue(Uint8Array.of(b));
            controller.close();
          },
        }),
        { headers: { "content-type": "text/event-stream; charset=utf-8" } },
      );
    },
  });
  assert.deepEqual(await collect(client.watch("x/y", event("x").task_id, { retryMs: 1 })), [
    event("先+ &"),
    event("done", "completed"),
  ]);
  assert.equal(
    requests[2],
    "https://example.org/prefix/topics/x%2Fy/tasks/T%2F%E6%96%B0%20%23/events?after=%E5%85%88%2B+%26",
  );
});

test("failed writes stay single-shot, credentials stay local and unsafe numbers fail", async () => {
  assert.throws(() => new SpooltailClient("http://example.com", { token: "x".repeat(32) }));
  assert.throws(() => new SpooltailClient("https://user@example.com"));
  let count = 0;
  const client = new SpooltailClient("https://example.com", {
    fetch: async () => {
      count++;
      throw new TypeError("disconnected");
    },
  });
  await assert.rejects(client.publish("jobs", event("a")), /disconnected/);
  await assert.rejects(client.latest("..", "x"), /segment/);
  await assert.rejects(
    client.settle(
      { topic: "x", group: "g", record: { offset: 1 }, generation: 2 ** 53 },
      { action: "ack" },
    ),
    /Unsafe/,
  );
  assert.throws(() => client.submit("reports", "r", "bad version", {}), /Invalid durable/);
  assert.throws(() => client.callback("reports", "r", "c", "name", undefined), /required/);
  assert.throws(() => client.decide("reports", "r", "q", "name", "no"), /boolean/);
  await assert.rejects(client.submit("reports", "r", "v1", { total: NaN }), /finite/);
  assert.equal(count, 1);
  const controller = new AbortController();
  const pending = client.watch("events", "x", { signal: controller.signal }).next();
  controller.abort();
  await assert.rejects(pending, { name: "AbortError" });
});

test("read-only replay compares each topic in journal order, rejecting mixed tasks", () => {
  const a = { topic: "s", offset: 1, event: event("a") };
  const b = { topic: "s", offset: 3, event: event("b", "completed") };
  const rows = [b, { topic: "feedback", offset: 2, event: event("a") }, a];
  const frames = replay(rows);
  assert.equal(rows[0], b);
  assert.equal(frames[2].previous, a);
  assert.deepEqual(frames[2].changes, ["status"]);
  assert.ok(frames[2].terminal);
  assert.throws(() => replay([a, a]));
  assert.throws(() => replay([a, { ...b, event: { ...b.event, task_id: "else" } }]));
});

test("watch bounds network retries and surfaces malformed frames immediately", async () => {
  let attempts = 0;
  const task = event("a").task_id;
  const options = { retries: 2, retryMs: 0 };
  const client = new SpooltailClient("https://example.org", {
    fetch: async () => {
      attempts++;
      throw new TypeError("offline");
    },
  });
  await assert.rejects(collect(client.watch("status", task, options)), /offline/);
  assert.equal(attempts, 3);

  const malformed = new SpooltailClient("https://example.org", {
    fetch: async () => {
      attempts++;
      return new Response('event: status\ndata: {"task_id":"wrong","event_id":"a"}\n\n', {
        headers: { "content-type": "text/event-stream" },
      });
    },
  });
  await assert.rejects(collect(malformed.watch("status", task, options)), /requested task/);
  assert.equal(attempts, 4);
});
