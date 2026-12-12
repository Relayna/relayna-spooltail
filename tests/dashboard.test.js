"use strict";

const assert = require("node:assert/strict");
const test = require("node:test");
const { readFileSync } = require("node:fs");
const { join } = require("node:path");
const {
  route, taskUrl, pageUrl, queueUrl, deadLetterUrl, redriveRequest, request,
  latestRequest, bytes, age, aggregate,
} = require("../src/dashboard/app.js");

test("navigation only uses known pages and keeps exact task IDs", () => {
  for (const hash of ["", "#constructor", "#__proto__", "#../stats", "#https://another.site"]) {
    assert.equal(pageUrl(route(hash)), "./api/overview");
  }
  const task = " T+7 /#🙂?&task_id=other ";
  const view = route(taskUrl(task));
  assert.deepEqual(view, { page: "tasks", task });
  const url = new URL(pageUrl(view, 34), "https://example.com/prefix/dashboard/");
  assert.equal(url.pathname, "/prefix/dashboard/api/tasks");
  assert.equal(url.searchParams.get("task_id"), task);
  assert.equal(url.searchParams.get("before"), "34");
  assert.equal(pageUrl(route(taskUrl(""))), "./api/tasks");
  assert.equal(pageUrl(route("#consumers?task_id=T7")), "./api/consumers");
});

test("cursor pagination preserves opaque broker tokens", () => {
  for (const name of ["queues", "consumers", "dead-letters"]) {
    const cursor = '["translations + 日本語","a/b #1",2]';
    const path = pageUrl(route("#" + name), cursor);
    assert.equal(path, `./api/${name}?` + new URLSearchParams({ after: cursor }));
  }
});

test("queue and dead letter paths isolate arbitrary segments", () => {
  assert.equal(queueUrl("task/s", "?a=b#c"), "../topics/task%2Fs/work/%3Fa%3Db%23c");
  for (const invalid of ["", ".", ".."]) {
    assert.throws(() => queueUrl(invalid, "x"));
    assert.throws(() => queueUrl("x", invalid));
  }
  for (const offset of [0, -1, 0.1, Number.MAX_SAFE_INTEGER + 1]) {
    assert.throws(() => deadLetterUrl({ topic: "a", group: "b", offset }));
  }
});

const summary = {
  topic: "work", group: "new york", offset: 125, generation: 4, task_id: "T7", event_id: "E42",
};
const detail = {
  generation: 4, record: { offset: 125, event: { task_id: "T7", event_id: "E42" } },
};

test("redrive pins the selected offset and inspected generation", async () => {
  const args = redriveRequest(summary, detail);
  const receipt = await request(...args, async (url, options) => {
    assert.equal(url, "../topics/work/work/new%20york/dead-letters/125/redrive");
    assert.equal(options.method, "POST");
    assert.equal(options.headers["Content-Type"], "application/json");
    assert.deepEqual(JSON.parse(options.body), { generation: 4 });
    assert.equal(options.mode, "same-origin");
    assert.equal(options.redirect, "error");
    assert.equal(options.cache, "no-store");
    return Response.json({ ok: true });
  });
  assert.deepEqual(receipt, { ok: true });
});

test("no redrive after a stale inspection or lost integer precision", () => {
  for (const change of [{ generation: 5 }, { offset: 1 }, { event_id: "E43" }, { task_id: "T8" }]) {
    assert.throws(() => redriveRequest({ ...summary, ...change }, detail), /changed/);
  }
  for (const generation of [0, -1, 2 ** 53]) {
    assert.throws(() => redriveRequest({ ...summary, generation }, { ...detail, generation }));
  }
});

test("errors from JSON, gateways and invalid responses reach the caller", async () => {
  const read = response => request("./api/tasks", {}, async () => response);
  await assert.rejects(read(Response.json({ error: "stale" }, { status: 409 })), /409 .*stale/);
  await assert.rejects(read(new Response("gateway", { status: 502 })), /502/);
  await assert.rejects(read(new Response("<html>Log in</html>")), /JSON/);
});

test("later navigation cancels pending fetches and suppresses out-of-order errors and data", async () => {
  const pending = [];
  const call = latestRequest((url, { signal }) => new Promise((resolve, reject) => {
    pending.push({ signal, resolve, reject });
  }));
  const one = call("/one");
  const two = call("/two");
  const three = call("/three");
  assert.equal(pending[0].signal.aborted, true);
  assert.equal(pending[1].signal.aborted, true);
  assert.equal(pending[2].signal.aborted, false);
  pending[2].resolve("fresh");
  pending[1].reject(new Error("old failure"));
  pending[0].resolve("stale");
  assert.deepEqual(await Promise.all([one, two, three]), [undefined, undefined, "fresh"]);
  const failed = call("/four");
  pending[3].reject(new Error("offline"));
  await assert.rejects(failed, /offline/);
});

test("rates include idle seconds and latency is weighted by actual events", () => {
  const summarize = rows => aggregate(rows, "publishes", "publish_ms");
  assert.deepEqual(summarize([]), { rate: null, mean: null });
  const idle = { publishes: 0, publish_ms: null };
  assert.deepEqual(summarize([idle]), { rate: 0, mean: null });
  assert.deepEqual(summarize([
    { publishes: 1, publish_ms: 10 }, idle,
    { publishes: 4, publish_ms: 5 }, idle, idle,
  ]), { rate: 1, mean: 6 });
});

test("age and space summaries distinguish missing measurements from zero", () => {
  assert.equal(bytes(null), "—");
  assert.equal(bytes(0), "0 B");
  assert.equal(bytes(2 ** 30), "1 GiB");
  assert.equal(age(null), "—");
  assert.equal(age(0), "0 ms");
  assert.equal(age(3599000), "59m");
  assert.equal(age(3600000), "1h 0m");
  assert.equal(age(90000000), "1d 1h");
});

test("the embedded UI needs no external resources or inline execution", () => {
  const source = name => readFileSync(join(__dirname, "../src/dashboard", name), "utf8");
  const html = source("index.html");
  // Splitting "Tasks" across inline elements exposes "Task s" to assistive technology.
  assert.match(html, /class="compact">Tasks<\/span>/);
  assert.match(html, /class="wide">Task explorer<\/span>/);
  assert.deepEqual([...html.matchAll(/<script\s+src="([^"]+)"/g)].map(m => m[1]), ["./app.js"]);
  assert.match(html, /<link rel="stylesheet" href="\.\/style\.css">/);
  assert.doesNotMatch(html, /<style\b|\son\w+=|\sstyle=|(?:href|src)="https?:/i);
  assert.doesNotMatch(source("app.js"), /innerHTML|outerHTML|insertAdjacentHTML|document\.write/);
  assert.doesNotMatch(source("style.css"), /@import|url\(/);
});

// Exercise rendering and event handlers without a browser dependency. The fake
// document records text, controls and requests. It does not model CSS or layout.
function dashboard(t) {
  class Element extends EventTarget {
    constructor(tag) { super(); this.tag = tag; this.nodes = []; }
    append(...nodes) { this.nodes.push(...nodes); }
    replaceChildren(...nodes) { this.nodes = nodes; }
    get textContent() { return this.nodes.map(node => node?.textContent ?? String(node)).join(" "); }
    set textContent(text) { this.nodes = [text]; }
    setAttribute(key, value) { this[key] = value; }
    classList = { toggle() {} };
    showModal() { this.open = true; }
    close() { this.open = false; this.dispatchEvent(new Event("close")); }
    focus() {}
    contains() { return false; }
    get elements() { return [this.nodes[0].nodes[1], this.nodes[1].nodes[1], this.nodes[2]]; }
    requestSubmit() { this.dispatchEvent(new Event("submit")); }
    *controls() {
      for (const child of this.nodes) {
        if (child?.tag === "button") yield child;
        if (child instanceof Element) yield* child.controls();
      }
    }
  }
  const elements = new Map();
  const get = selector => {
    if (!elements.has(selector)) elements.set(selector, new Element(selector));
    return elements.get(selector);
  };
  const data = new Map();
  const calls = [];
  const environment = {
    document: Object.assign(new EventTarget(), {
      hidden: true, createElement: tag => new Element(tag), querySelector: get, querySelectorAll: () => [],
    }),
    window: Object.assign(new EventTarget(), { scrollTo() {} }),
    location: { hash: "", host: "example.com" },
    ResizeObserver: class { observe() {} },
    fetch: async (url, options) => {
      calls.push({ url, options });
      if (!data.has(url)) throw new Error("Offline");
      return Response.json(data.get(url));
    },
  };
  for (const [key, value] of Object.entries(environment)) {
    const descriptor = Object.getOwnPropertyDescriptor(globalThis, key);
    t.after(() => {
      if (descriptor) Object.defineProperty(globalThis, key, descriptor);
      else delete globalThis[key];
    });
    globalThis[key] = value;
  }
  const render = () => new Promise(resolve => setImmediate(resolve));
  async function navigate(hash) {
    location.hash = hash;
    window.dispatchEvent(new Event("hashchange"));
    await render();
  }
  async function click(parent, label) {
    const button = [...get(parent).controls()].find(b => b.textContent === label);
    assert.ok(button, `Could not find ${label}`);
    assert.ok(!button.disabled);
    button.dispatchEvent(new Event("click"));
    await render();
  }
  return { get, data, calls, navigate, click, render };
}

test("dashboard renders pages, handles offline refresh and confirms redrive before sending", async t => {
  const { get, data, calls, navigate, click, render } = dashboard(t);
  data.set("./api/overview", {
    version: "test", uptime_s: 2, partitions: [0], active_leases: 4, waiting_workers: 1,
    samples: [{ at_ms: 1000, publishes: 8, claims: 4, publish_ms: 5, claim_ms: 1 }],
    stats: { raw_journal_bytes: 1024, packed_journal_bytes: 1024, free_bytes: 4096, disk_reserve_bytes: 0 },
  });
  require("../src/dashboard/app.js").init();
  await render();
  assert.equal(get("#publish-rate").textContent, "8");
  assert.equal(get("#leases").textContent, "4");
  assert.equal(get("#journal").textContent, "2 KiB");
  get("#latency").onclick();
  assert.equal(get("#unit").textContent, "Mean ms");
  get("#samples").onclick();
  assert.match(get("#detail").textContent, /Mean publish/);
  get("dialog").close();

  data.set("./api/queues", { items: [{ topic: "work", group: "worker", queue_depth: 12 }], next: "+" });
  data.set("./api/queues?after=%2B", { items: [] });
  await navigate("#queues");
  assert.match(get("#content").textContent, /worker.*12/);
  data.set("../topics/work/work/worker/stats", { retries_total: 125 });
  await click("#content", "work");
  assert.match(get("#detail").textContent, /Retries since startup 125/);
  get("#close").onclick();
  get("#next").onclick();
  await render();
  assert.match(get("#content").textContent, /No more results/);
  get("#previous").onclick();
  await render();
  assert.match(get("#content").textContent, /worker/);
  data.delete("./api/queues");
  get("#refresh").onclick();
  await render();
  assert.match(get("#error").textContent, /Offline/);
  assert.equal(get("#poll-label").textContent, "Retry · 5s");
  get("#poll").onclick();
  assert.equal(get("#poll-label").textContent, "Paused");
  assert.match(get("#content").textContent, /worker/);

  data.set("./api/consumers", { items: [
    { topic: "work", group: "audit", managed: true, member_id: "reader", assignment_epoch: 1, retention_gap: true },
    { topic: "work", group: "checkpoint", managed: false },
  ] });
  await navigate("#consumers");
  get("#poll").onclick();
  await render();
  assert.equal(get("#poll-label").textContent, "Live · 5s");
  assert.match(get("#content").textContent, /reader.*Retention gap.*Manual/);

  const item = { ...summary, event: { ...detail.record.event, status: "failed", user: "<img src=x>" },
    leases: [{ group: "workers", state: "dead", reason: "Missing input", generation: 4 }] };
  data.set("./api/tasks", { items: [item] });
  data.set("./api/tasks?task_id=T7", { items: [item] });
  await navigate("#tasks");
  assert.match(get("#content").textContent, /T7.*failed/);
  await navigate(taskUrl("T7"));
  assert.match(get("#content").textContent, /Generation 4.*Missing input/);
  await click("#content", "Payload");
  assert.match(get("#detail").textContent, /<img src=x>/);
  get("dialog").close();

  data.set("./api/dead-letters", { items: [summary] });
  await navigate("#dead-letters");
  data.set(deadLetterUrl(summary), { ...detail, generation: 5 });
  await click("#content", "Inspect");
  assert.match(get("#detail").textContent, /dead letter changed/);
  assert.equal([...get("#detail").controls()].length, 0);
  get("#close").onclick();
  data.set(deadLetterUrl(summary), detail);
  await click("#content", "Inspect");
  await click("#detail", "Redrive…");
  await click("#detail", "Cancel");
  assert.ok(calls.every(call => !call.options.method));
  await click("#detail", "Redrive…");
  await click("#detail", "Confirm redrive");
  assert.match(get("#detail").textContent, /retry the same generation/);
  data.set(deadLetterUrl(summary) + "/redrive", { ok: true });
  data.set("./api/dead-letters", { items: [] });
  await click("#detail", "Confirm redrive");
  const posts = calls.filter(call => call.options.method === "POST");
  assert.equal(posts.length, 2);
  assert.equal(posts[0].options.body, posts[1].options.body);
  assert.match(get("#notice").textContent, /Redrive accepted/);
  assert.match(get("#content").textContent, /No dead letters/);
  assert.equal(get("dialog").open, false);
});
