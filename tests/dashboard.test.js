"use strict";

const assert = require("node:assert/strict");
const test = require("node:test");
const { readFileSync } = require("node:fs");
const { join } = require("node:path");
const {
  route, taskUrl, pageUrl, queueUrl, deadLetterUrl, redriveRequest, request,
  latestRequest, bytes, age, aggregate,
} = require("../dashboard/model.mjs");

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
  const components = join(__dirname, "../dashboard");
  const app = readFileSync(join(components, "App.svelte"), "utf8");
  // Splitting "Tasks" across inline elements exposes "Task s" to assistive technology.
  assert.match(app, /class="compact">Tasks<\/span>/);
  assert.match(app, /class="wide">Task explorer<\/span>/);
  assert.deepEqual([...html.matchAll(/<script\s+src="([^"]+)"/g)].map(m => m[1]), ["./app.js"]);
  assert.match(html, /<link rel="stylesheet" href="\.\/style\.css">/);
  assert.doesNotMatch(html, /<style\b|\son\w+=|\sstyle=|(?:href|src)="https?:/i);
  for (const dir of [components, join(components, "ui")]) {
    for (const path of require("node:fs").readdirSync(dir).filter(p => /\.(svelte|mjs)$/.test(p))) {
      assert.doesNotMatch(readFileSync(join(dir, path), "utf8"), /\{@html|innerHTML|outerHTML|insertAdjacentHTML|document\.write/);
    }
  }
  const css = source("style.css");
  const font = "./fonts/Manrope-4.505.woff2";
  assert.ok(html.includes('rel="preload" href="' + font + '" as="font"'));
  assert.match(css, /--font-sans: Manrope, system-ui, sans-serif/);
  assert.ok(css.includes('url("' + font + '")'));
  assert.doesNotMatch(css.replace('url("' + font + '")', ""), /@import|url\(/i);
});

// Exercise the same compiled Svelte application served by the broker.
const { createRequire } = require("node:module");
const { JSDOM } = createRequire(join(__dirname, "../dashboard/package.json"))("jsdom");
const html = readFileSync(join(__dirname, "../src/dashboard/index.html"), "utf8");
const bundle = readFileSync(join(__dirname, "../src/dashboard/app.js"), "utf8");
const text = node => [...node.childNodes].map(child => child.nodeType === 1 ? text(child)
  : child.nodeType === 3 ? child.textContent : "").join(" ").replace(/\s+/g, " ").trim();

function dashboard(t) {
  const dom = new JSDOM(html, { url: "http://localhost/dashboard/", runScripts: "outside-only" });
  const { window } = dom;
  // jsdom does not implement native modal dialogs.
  Object.assign(window.HTMLDialogElement.prototype, {
    showModal() { this.open = true; }, close() { this.open = false; },
  });
  const get = selector => window.document.querySelector(selector);
  const data = new Map();
  const calls = [];
  Object.assign(window, {
    scrollTo() {},
    ResizeObserver: class { observe() {} disconnect() {} },
    fetch: async (url, options) => {
      calls.push({ url, options });
      if (!data.has(url)) throw new Error("Offline");
      return Response.json(data.get(url));
    },
  });
  t.after(() => window.close());
  const render = () => new Promise(resolve => setImmediate(resolve));
  async function start(hash = "#overview") {
    window.history.replaceState(null, "", hash);
    window.eval(bundle);
    await render();
  }
  async function navigate(hash) {
    window.history.replaceState(null, "", hash);
    window.dispatchEvent(new window.Event("hashchange"));
    await render();
  }
  async function click(parent, label) {
    const button = [...get(parent).querySelectorAll("button")].find(b => text(b) === label);
    assert.ok(button, "Could not find " + label);
    assert.ok(!button.disabled);
    button.click();
    await render();
  }
  return { window, get, data, calls, start, navigate, click, render };
}

test("distribution tube motion is opt-in and clipped to the measured share", () => {
  const source = name => readFileSync(join(__dirname, "../src/dashboard", name), "utf8");
  const css = source("style.css");
  assert.match(css, /@media \(prefers-reduced-motion: no-preference\)\s*\{\s*\.flow\s*\{\s*animation:/);
  assert.match(css, /#poll\.paused[^}]*--flow-state: paused/);
  assert.match(source("index.html"), /<symbol id="liquid" overflow="hidden">[^]*?<rect class="flow"/);
  assert.doesNotMatch(css, /\.tube\s*\{[^}]*animation:/);
});

function tubeWidths(chart) {
  return [...chart.children].map(row => {
    const tube = row.querySelector("svg");
    if (!tube) return null;
    assert.equal(tube.getAttribute("aria-hidden"), "true");
    assert.equal(tube.firstElementChild.getAttribute("href"), "#liquid");
    return tube.firstElementChild.getAttribute("width");
  });
}

test("queue counts and shares use the same all-queue total across pages", async t => {
  const { start, window, get, data, render, navigate } = dashboard(t);
  const row = (group, queue_depth) => ({ topic: "orders", group, queue_depth });
  data.set("./api/queues", { items: [row("a", 3), row("b", 12), row("c", 0)], total_queue_depth: 20, next: "next" });
  data.set("./api/queues?after=next", { items: [row("d", 1), row("e", 4)], total_queue_depth: 20 });
  await start("#queues");
  const chart = () => get("#queue-bars");
  assert.equal(get("#list-title").textContent, "Queue details");
  assert.equal(get("#queue-chart").hidden, false);
  assert.match(get("#chart-scale").textContent, /Share of 20 messages across all queues/);
  assert.deepEqual(tubeWidths(chart()), ["15%", "60%", "0%"]);
  const axis = get("#queue-axis");
  assert.equal(text(axis), "0% 25% 50% 75% 100%");
  assert.deepEqual([...axis.children].map(tick => tick.getAttribute("x")), ["0%", "25%", "50%", "75%", "100%"]);
  const firstBar = chart().querySelector("svg");
  assert.deepEqual([...firstBar.querySelectorAll("rect")].map(tick => tick.getAttribute("x")), ["25%", "50%", "75%"]);
  assert.equal(text(chart()).replace(/\s+/g, " "), "orders a 3 15% orders b 12 60% orders c 0 0%");
  assert.match(text(get("#content")), /Messages.*orders a 3.*orders b 12.*orders c 0/);

  get("#next").click();
  await render();
  assert.deepEqual(tubeWidths(chart()), ["5%", "20%"]);
  assert.match(get("#chart-scale").textContent, /Share of 20 messages across all queues/);
  assert.match(text(chart()), /orders d 1\s+5% .*orders e 4\s+20%/);

  async function update(items, total_queue_depth) {
    data.set("./api/queues?after=next", { items, total_queue_depth });
    get("#refresh").click();
    await render();
  }
  await update([row("d", 7), row("e", 23)], 45);
  assert.deepEqual(tubeWidths(chart()), [(7 / 45 * 100) + "%", (23 / 45 * 100) + "%"]);
  assert.match(text(chart()), /15.56%.*51.11%/);
  await update([row("d", 0)], 0);
  assert.deepEqual(tubeWidths(chart()), ["0%"]);
  assert.match(text(chart()), /orders d 0\s+—/);
  assert.match(get("#chart-scale").textContent, /empty/);
  await update([row("d", null)], 8);
  assert.deepEqual(tubeWidths(chart()), [null]);
  assert.match(text(chart()), /orders d —/);
  await update([row("d", 3)], undefined);
  assert.deepEqual(tubeWidths(chart()), [null]);
  assert.match(text(chart()), /orders d 3 —/);
  assert.match(get("#chart-scale").textContent, /unavailable/);
  data.set("./api/queues?after=next", { items: [] });
  get("#refresh").click();
  await render();
  assert.equal(get("#queue-chart").hidden, true);
  get("#previous").click();
  await render();
  assert.equal(get("#queue-chart").hidden, false);
  await navigate("#tasks");
  assert.equal(get("#queue-chart"), null);
});

test("Queues separates each message share from shared storage utilization", async t => {
  const { start, window, get, data, render, navigate } = dashboard(t);
  const page = {
    items: [{ topic: "orders", group: "delivery", queue_depth: 4 }], total_queue_depth: 4,
    capacity: { usable_bytes: 4096, available_bytes: 3072 },
  };
  data.set("./api/queues", page);
  await start("#queues");
  const meter = () => get("#storage-meter");
  assert.equal(get("#queue-storage").hidden, false);
  assert.equal(meter().hidden, false);
  assert.equal(meter().value, 0.25);
  assert.equal(get("#storage-percent").textContent, "25% used");
  assert.equal(get("#storage-used").textContent, "1 KiB used of 4 KiB usable");
  assert.equal(get("#storage-available").textContent, "3 KiB available");
  assert.deepEqual(tubeWidths(get("#queue-bars")), ["100%"]);

  async function refresh(capacity) {
    page.capacity = capacity;
    get("#refresh").click();
    await render();
  }
  await refresh({ usable_bytes: 4096, available_bytes: 4096 });
  assert.equal(meter().value, 0);
  assert.equal(get("#storage-percent").textContent, "0% used");
  await refresh(null);
  assert.equal(meter().hidden, true);
  assert.equal(get("#storage-percent").textContent, "Unavailable");
  assert.equal(get("#storage-available").textContent, "");
  assert.deepEqual(tubeWidths(get("#queue-bars")), ["100%"]);
  page.items = [];
  page.total_queue_depth = 0;
  await refresh({ usable_bytes: 4096, available_bytes: 0 });
  assert.equal(get("#queue-chart").hidden, true);
  assert.equal(meter().hidden, false);
  assert.equal(meter().value, 1);
  assert.equal(get("#storage-percent").textContent, "100% used");
  await refresh({ usable_bytes: 0, available_bytes: 0 });
  assert.equal(meter().hidden, true);
  assert.equal(get("#storage-percent").textContent, "No usable space");
  assert.equal(get("#storage-available").textContent, "0 B available");
  await navigate("#tasks");
  assert.equal(get("#queue-storage"), null);
});

test("Consumers charts retained records independently of assignment pages, offsets and lag", async t => {
  const { start, window, get, data, render, navigate } = dashboard(t);
  const row = { topic: "orders", group: "audit", partition: 0, checkpoint: 300, latest_offset: 900, lag: 1 };
  const counts = [{ partition: 0, retained: 2 }, { partition: 3, retained: 8 }, { partition: 7, retained: 0 }];
  const url = "./api/consumers";
  const next = url + "?after=more";
  data.set(url, { items: [row, { ...row, group: "metrics" }], partition_counts: counts, next: "more" });
  data.set(next, { items: [], partition_counts: counts });
  await start("#consumers");
  const bars = () => get("#partition-bars");
  const widths = () => tubeWidths(bars());
  const shares = () => [...bars().querySelectorAll("dd small")].map(n => n.textContent);
  assert.equal(get("#partition-chart").hidden, false);
  assert.match(get("#partition-total").textContent, /Share of 10 retained messages across all topics/);
  assert.match(get("#partition-scale").textContent, /100% means one partition/);
  const axis = get("#partition-axis");
  assert.equal(text(axis), "0% 25% 50% 75% 100%");
  assert.deepEqual([...axis.children].map(tick => tick.getAttribute("x")), ["0%", "25%", "50%", "75%", "100%"]);
  const tube = bars().children[1].querySelector("svg");
  assert.equal(tube.getAttribute("class"), "tube");
  assert.deepEqual([...tube.querySelectorAll("rect")].map(mark => mark.getAttribute("x")), ["25%", "50%", "75%"]);
  assert.equal(text(bars()).replace(/\s+/g, " "), "Partition 0 2 20% Partition 3 8 80% Partition 7 0 0%");
  assert.deepEqual(widths(), ["20%", "80%", "0%"]);
  assert.match(text(get("#content")), /audit.*300 900 1.*metrics/);
  get("#next").click();
  await render();
  assert.deepEqual(widths(), ["20%", "80%", "0%"]);
  const update = async retained => {
    data.set(next, { items: [], partition_counts: retained.map((n, partition) => ({ partition, retained: n })) });
    get("#refresh").click();
    await render();
  };
  await update([1, 2]);
  assert.deepEqual(widths(), [1 / 3 * 100 + "%", 2 / 3 * 100 + "%"]);
  assert.deepEqual(shares(), ["33.33%", "66.67%"]);
  await update([1, 99999]);
  assert.deepEqual(shares(), ["<0.01%", ">99.99%"]);
  await update([10]);
  assert.deepEqual(shares(), ["100%"]);
  data.set(next, { items: [], partition_counts: [counts[2]] });
  get("#refresh").click();
  await render();
  assert.deepEqual(widths(), ["0%"]);
  assert.deepEqual(shares(), ["—"]);
  assert.equal(text(get("#partition-axis")), "");
  assert.match(get("#partition-scale").textContent, /No retained messages/);
  for (const missing of [undefined, [{ partition: 0, retained: null }]]) {
    data.set(next, { items: [row], partition_counts: missing });
    get("#refresh").click();
    await render();
    assert.equal(bars().children.length, 0);
    assert.equal(get("#partition-total").textContent, "");
    assert.match(get("#partition-scale").textContent, /unavailable/);
    assert.match(text(get("#content")), /audit.*300 900 1/);
  }
  await navigate("#queues");
  assert.equal(get("#partition-chart"), null);
});

test("Consumers filters the full partition snapshot by topic independently of assignments", async t => {
  const { start, window, get, data, calls, render } = dashboard(t);
  const url = "./api/consumers";
  const topic = "通知 <east> / #1";
  const snapshot = {
    partition_counts: [{ partition: 0, retained: 4 }, { partition: 3, retained: 6 }, { partition: 7, retained: 0 }],
    partition_counts_by_topic: { [topic]: { 0: 1, 3: 3 }, orders: { 0: 3, 3: 2 }, ["__proto__"]: { 3: 1 }, empty: {} },
  };
  data.set(url, { ...snapshot, items: [{ topic: "orders", group: "audit", lag: 90 }], next: "more" });
  data.set(url + "?after=more", { ...snapshot, items: [] });
  await start("#consumers");
  const filter = () => get("#partition-topic");
  const bars = () => get("#partition-bars");
  const choose = async value => {
    filter().value = value;
    filter().dispatchEvent(new window.Event("change", { bubbles: true }));
    await render();
  };
  assert.deepEqual([...filter().options].map(o => o.textContent), ["All topics", topic, "orders", "__proto__", "empty"]);
  assert.deepEqual(tubeWidths(bars()), ["40%", "60%", "0%"]);
  get("#poll").click();
  await choose("__proto__");
  assert.deepEqual(tubeWidths(bars()), ["0%", "100%", "0%"]);
  await choose("empty");
  assert.match(get("#partition-scale").textContent, /No retained messages/);
  assert.deepEqual([...bars().querySelectorAll("dd small")].map(n => n.textContent), ["—", "—", "—"]);
  await choose(topic);
  assert.equal(calls.length, 1);
  assert.match(get("#partition-total").textContent, /4 retained messages in .*通知 <east> /);
  assert.match(get("#partition-scale").textContent, /for this topic/);
  assert.equal(text(bars()).replace(/\s+/g, " "), "Partition 0 1 25% Partition 3 3 75% Partition 7 0 0%");
  assert.match(text(get("#content")), /orders.*audit/);
  get("#next").click();
  await render();
  assert.equal(filter().value, topic);
  assert.deepEqual(tubeWidths(bars()), ["25%", "75%", "0%"]);
  snapshot.partition_counts[0].retained += 2;
  snapshot.partition_counts_by_topic[topic][0] += 2;
  snapshot.partition_counts_by_topic.new = {};
  get("#refresh").click();
  await render();
  assert.equal(filter().value, topic);
  assert.deepEqual(tubeWidths(bars()), ["50%", "50%", "0%"]);
  await choose("");
  assert.match(get("#partition-total").textContent, /12 retained messages across all topics/);
});

test("Overview and Queues share storage utilization and keep queue shares separate", async t => {
  const { start, window, get, data, render, navigate } = dashboard(t);
  const view = {
    partitions: [0], samples: [], stats: { free_bytes: 4096, disk_reserve_bytes: 1024 },
    queue: { groups: 2, queue_depth: 6, ready: 3, leased: 2, delayed: 1, items: [
      { topic: "orders", group: "billing", queue_depth: 6 },
      { topic: "orders", group: "delivery", queue_depth: 0 },
    ] },
    capacity: { available_bytes: 3072, usable_bytes: 12288 },
  };
  data.set("./api/overview", view);
  await start();
  assert.equal(get("#queue-depth").textContent, "6 messages");
  assert.equal(get("#queue-groups").textContent, "across 2 work groups");
  assert.equal(get("#queue-summary").hidden, false);
  assert.equal(text(get("#queue-bars")).trim().replace(/\s+/g, " "), "orders billing 6 100% orders delivery 0 0%");
  assert.deepEqual(tubeWidths(get("#queue-bars")), ["100%", "0%"]);
  assert.match(get("#chart-scale").textContent, /Share of 6 messages across all queues/);
  assert.equal(text(get("#queue-states")), "Ready 3 Leased 2 Delayed 1");
  const meter = () => get("#storage-meter");
  assert.equal(get("#queue-storage").hidden, false);
  assert.equal(get("#storage-available").textContent, "3 KiB available");
  assert.equal(get("#storage-percent").textContent, "75% used");
  assert.equal(get("#storage-used").textContent, "9 KiB used of 12 KiB usable");
  assert.equal(meter().value, 0.75);
  assert.equal(get("#view-queues").hidden, false);
  data.set("./api/queues", {
    items: view.queue.items, total_queue_depth: view.queue.queue_depth, capacity: view.capacity,
  });
  await navigate("#queues");
  assert.equal(get("#queue-summary").hidden, true);
  assert.equal(get("#view-queues").hidden, true);
  assert.equal(get("#chart-scale").hidden, false);
  assert.equal(meter().value, 0.75);
  assert.deepEqual(tubeWidths(get("#queue-bars")), ["100%", "0%"]);
  await navigate("#overview");
  assert.equal(get("#queue-summary").hidden, false);
  assert.equal(get("#view-queues").hidden, false);
  assert.equal(get("#chart-scale").hidden, true);

  async function refresh(capacity) {
    view.capacity = capacity;
    get("#refresh").click();
    await render();
    assert.equal(get("#error").hidden, true);
  }
  view.queue = { groups: 1, queue_depth: 1, ready: 1, leased: 0, delayed: 0,
    items: [{ topic: "orders", group: "delivery", queue_depth: 1 }] };
  await refresh(view.capacity);
  assert.equal(get("#queue-depth").textContent, "1 message");
  assert.equal(get("#queue-groups").textContent, "across 1 work group");
  assert.equal(text(get("#queue-bars")).trim().replace(/\s+/g, " "), "orders delivery 1 100%");
  assert.equal(meter().value, 0.75);
  await refresh({ available_bytes: 0, usable_bytes: 1024 });
  assert.equal(get("#storage-available").textContent, "0 B available");
  assert.equal(get("#storage-percent").textContent, "100% used");
  assert.equal(meter().value, 1);
  await refresh({ available_bytes: 0, usable_bytes: 0 });
  assert.equal(meter().hidden, true);
  assert.equal(get("#storage-percent").textContent, "No usable space");
  view.queue = { groups: 0, items: [], queue_depth: 0, ready: 0, leased: 0, delayed: 0 };
  await refresh(undefined);
  assert.equal(get("#distribution-note").hidden, true);
  assert.equal(text(get("#queue-bars")), "");
  assert.equal(get("#queue-depth").textContent, "0 messages");
  assert.equal(get("#storage-percent").textContent, "Unavailable");
  assert.equal(meter().hidden, true);
  await refresh({ available_bytes: 1024, usable_bytes: 1024 });
  assert.equal(meter().hidden, false);
  assert.equal(meter().value, 0);
});

test("task statuses share a badge style in recent events and search results", async t => {
  const { start, window, get, data, render, navigate } = dashboard(t);
  const statuses = ["queued", "running", "completed", "failed", "awaiting manual review", null];
  const items = statuses.map(status => ({
    ...summary, event: { status }, leases: [{ state: "done", group: "worker" }],
  }));
  data.set("./api/tasks", { items });
  data.set("./api/tasks?task_id=T7", { items });
  function badges(node) {
    return [...node.querySelectorAll('[data-slot="badge"].task-status')].map(n => [n.textContent, n.dataset.variant, n.className]);
  }
  await start("#tasks");
  const recent = badges(get("#content"));
  assert.deepEqual(recent.map(([label]) => label), [...statuses.slice(0, -1), "Event"]);
  assert.equal(recent[2][1], "success");
  assert.equal(recent[3][1], "warning");
  await navigate(taskUrl("T7"));
  assert.deepEqual(badges(get("#content")), recent);
});

test("dead letters summarize only the displayed page and preserve inspection details", async t => {
  const { start, window, get, data, render, click, navigate, calls } = dashboard(t);
  const reason = "Invalid <input>\n" + "x".repeat(300);
  const first = { ...summary, reason, partition: 0 };
  const second = { ...summary, offset: 126, partition: 1 };
  const third = { ...second, group: "other" };
  data.set("./api/dead-letters", { items: [first, second, third], next: "more" });
  data.set("./api/dead-letters?after=more", { items: [second] });
  data.set(deadLetterUrl(first), detail);
  await start("#dead-letters");
  assert.equal(get("#dead-summary").textContent, "This page · 3 messages · 2 queues · 2 partitions");
  assert.ok(get("#content").textContent.includes(reason));
  assert.match(text(get("#content")), /No reason supplied/);
  const [inspect] = get("#content").querySelectorAll("button");
  assert.equal(inspect.getAttribute("aria-haspopup"), "dialog");
  assert.match(inspect.getAttribute("aria-label"), /Inspect T7 .*new york.*125/);
  inspect.focus();
  await click("#content", "Inspect");
  assert.ok(get("#detail").textContent.includes(reason));
  assert.match(text(get("#detail")), /Task T7.*Topic work.*Work group new york.*Partition 0.*Offset 125.*Generation 4/);
  assert.match(text(get("#detail")), /Original event Event ID\s+E42/);
  get("dialog").dispatchEvent(new window.Event("cancel", { cancelable: true }));
  await render();
  assert.equal(get("dialog"), null);
  assert.equal(window.document.activeElement, inspect);
  get("#next").click();
  await render();
  assert.equal(get("#dead-summary").textContent, "This page · 1 message · 1 queue · 1 partition");
  await click("#content", "Inspect");
  assert.match(text(get("#detail")), /No reason supplied.*Offline/);
  assert.equal([...get("#detail").querySelectorAll("button")].length, 0);
  assert.ok(calls.every(call => !call.options.method));
  await navigate("#queues");
  assert.equal(get("#dead-summary"), null);
});

test("dashboard renders pages, handles offline refresh and confirms redrive before sending", async t => {
  const { start, window, get, data, calls, navigate, click, render } = dashboard(t);
  data.set("./api/overview", {
    version: "test", uptime_s: 2, partitions: [0], active_leases: 4, waiting_workers: 1,
    samples: [{ at_ms: 1000, publishes: 8, claims: 4, publish_ms: 5, claim_ms: 1 }],
    stats: { raw_journal_bytes: 1024, packed_journal_bytes: 1024, free_bytes: 4096, disk_reserve_bytes: 0 },
  });
  await start();
  assert.equal(get("#publish-rate").textContent, "8");
  assert.equal(get("#leases").textContent, "4");
  assert.equal(get("#journal").textContent, "2 KiB");
  get("#latency").click();
  await render();
  assert.equal(get("#unit").textContent, "Mean ms");
  get("#samples").click();
  await render();
  assert.match(text(get("#detail")), /Mean publish/);
  get("#close").click();
  await render();

  data.set("./api/queues", { items: [{ topic: "work", group: "worker", queue_depth: 12 }], next: "+" });
  data.set("./api/queues?after=%2B", { items: [] });
  await navigate("#queues");
  assert.match(text(get("#content")), /worker.*12/);
  data.set("../topics/work/work/worker/stats", { retries_total: 125 });
  await click("#content", "work");
  assert.match(text(get("#detail")), /Retries since startup 125/);
  get("#close").click();
  get("#next").click();
  await render();
  assert.match(text(get("#content")), /No more results/);
  get("#previous").click();
  await render();
  assert.match(text(get("#content")), /worker/);
  data.delete("./api/queues");
  get("#refresh").click();
  await render();
  assert.match(get("#error").textContent, /Offline/);
  assert.equal(get("#poll-label").textContent, "Retry");
  assert.equal(get("#interval").value, "5");
  get("#poll").click();
  await render();
  assert.equal(get("#poll-label").textContent, "Paused");
  assert.match(text(get("#content")), /worker/);

  data.set("./api/consumers", { items: [
    { topic: "work", group: "audit", managed: true, member_id: "reader", assignment_epoch: 1, retention_gap: true },
    { topic: "work", group: "checkpoint", managed: false },
  ] });
  await navigate("#consumers");
  get("#poll").click();
  await render();
  assert.equal(get("#poll-label").textContent, "Live · 5s");
  assert.match(text(get("#content")), /reader.*Retention gap.*Manual/);

  const item = { ...summary, event: { ...detail.record.event, status: "failed", user: "<img src=x>" },
    leases: [{ group: "workers", state: "dead", reason: "Missing input", generation: 4 }] };
  data.set("./api/tasks", { items: [item] });
  data.set("./api/tasks?task_id=T7", { items: [item] });
  await navigate("#tasks");
  assert.match(text(get("#content")), /T7.*failed/);
  await navigate(taskUrl("T7"));
  assert.match(text(get("#content")), /Generation 4.*Missing input/);
  await click("#content", "Payload");
  assert.match(text(get("#detail")), /<img src=x>/);
  assert.equal(get("#detail img"), null);
  get("#close").click();
  await render();

  data.set("./api/dead-letters", { items: [summary] });
  await navigate("#dead-letters");
  data.set(deadLetterUrl(summary), { ...detail, generation: 5 });
  await click("#content", "Inspect");
  assert.match(text(get("#detail")), /dead letter changed/);
  assert.equal([...get("#detail").querySelectorAll("button")].length, 0);
  get("#close").click();
  data.set(deadLetterUrl(summary), detail);
  await click("#content", "Inspect");
  await click("#detail", "Redrive…");
  assert.equal(window.document.activeElement.textContent, "Cancel");
  await click("#detail", "Cancel");
  assert.equal(window.document.activeElement.textContent, "Redrive…");
  assert.ok(calls.every(call => !call.options.method));
  await click("#detail", "Redrive…");
  await click("#detail", "Confirm redrive");
  assert.match(text(get("#detail")), /retry the same generation/);
  data.set(deadLetterUrl(summary) + "/redrive", { ok: true });
  data.set("./api/dead-letters", { items: [] });
  await click("#detail", "Confirm redrive");
  const posts = calls.filter(call => call.options.method === "POST");
  assert.equal(posts.length, 2);
  assert.equal(posts[0].options.body, posts[1].options.body);
  assert.match(get("#notice").textContent, /Redrive accepted/);
  assert.match(text(get("#content")), /No dead letters/);
  assert.equal(get("dialog"), null);
});

test("queue refresh interval follows Overview and Queues and stops while paused", async t => {
  const { start, window, get, data, render, navigate } = dashboard(t);
  data.set("./api/queues", { items: [], total_queue_depth: 0 });
  data.set("./api/overview", { partitions: [0], samples: [], stats: {} });
  const timers = new Map();
  Object.defineProperty(window.document, "hidden", { value: false });
  window.setTimeout = (fn, ms) => {
    if (!ms) return setTimeout(fn);
    timers.set(fn, ms);
    return fn;
  };
  window.clearTimeout = fn => timers.delete(fn);
  await start("#queues");
  assert.deepEqual([...timers.values()], [5000]);
  get("#interval").value = "1";
  get("#interval").dispatchEvent(new window.Event("change", { bubbles: true }));
  await render();
  assert.deepEqual([...timers.values()], [1000]);
  await navigate("#overview");
  assert.equal(get("#interval").value, "1");
  assert.deepEqual([...timers.values()], [1000]);
  get("#poll").click();
  await render();
  assert.equal(timers.size, 0);
});

test("shadcn controls retain form semantics and forward exact queue identifiers", async t => {
  const { start, get, window, data, click, render, calls } = dashboard(t);
  const topic = "invoice/test";
  const group = "delivery & receipts";
  data.set("./api/queues", { items: [{ topic, group, queue_depth: 7 }], total_queue_depth: 7 });
  data.set(queueUrl(topic, group) + "/stats", { queue_depth: 7 });
  await start("#queues");
  assert.ok(get('[data-slot="card"] [data-slot="table"]'));
  assert.ok(get('[data-slot="button-group"] [data-slot="native-select"]'));
  await click("#browser", "Inspect queue");
  const inputs = get("#detail").querySelectorAll('[data-slot="input"]');
  assert.equal(inputs.length, 2);
  [topic, group].forEach((value, i) => {
    inputs[i].value = value;
    inputs[i].dispatchEvent(new window.Event("input", { bubbles: true }));
  });
  assert.equal(get('#detail [data-slot="button"]').type, "submit");
  await click("#detail", "Load statistics");
  assert.equal(calls.at(-1).url, "../topics/invoice%2Ftest/work/delivery%20%26%20receipts/stats");
  assert.match(text(get("#detail")), /Messages in queue 7/);
  get("#close").click();
  await render();
  assert.equal(get("dialog"), null);
  assert.ok(calls.every(call => !call.options.method));
});

test("filter URLs isolate tabs and preserve opaque cursors, zero values and literal query text", () => {
  const { filterUrl } = require("../dashboard/filters.mjs");
  const topic = "a+b / #東京?";
  const url = filterUrl("tasks", { task_id: "C&1", topic, partition: 0, status: "running", before: "bad", state: "dead" });
  const params = new URL(pageUrl(route(url), 90), "http://localhost").searchParams;
  assert.deepEqual(Object.fromEntries(params), { task_id:"C&1", status:"running", topic, partition:"0", before:"90" });
  assert.equal(pageUrl(route("#queues?status=x&after=invalid&min_depth=0"), "+#"), "./api/queues?min_depth=0&after=%2B%23");
});

test("filter drafts survive refresh, ranges validate, and applied chips reset pagination", async t => {
  const { start, window, get, data, calls, render } = dashboard(t);
  const page = { items: [{ topic: "sales", group: "north", queue_depth: 2 }], total_queue_depth: 2,
    matching_queues: 1, topics: ["sales", "stock"], groups: ["north"] };
  const url = "./api/queues?state=active&topic=sales&min_depth=0&max_depth=4";
  data.set("./api/queues",page);
  data.set(url,{ ...page, next: "more" });
  data.set(url+"&after=more",page);
  data.set(url.replace("topic=sales&",""),page);
  await start("#queues");
  const edit = (id, value) => {
    const el = get("#filter-"+id);
    el.value = value;
    el.dispatchEvent(new window.Event(el.tagName === "SELECT" ? "change" : "input", { bubbles: true }));
  };
  const change = async selector => {
    const done = new Promise(resolve => window.addEventListener("hashchange", resolve, { once:true }));
    get(selector).click();
    await done;
    await render();
  };
  get("#more-filters").click();
  await render();
  edit("state","active"); edit("topic","sales"); edit("min_depth","5"); edit("max_depth","4");
  get("#refresh").click();
  await render();
  assert.equal(get("#filter-topic").value, "sales");
  get("#apply-filters").click();
  await render();
  assert.match(text(get(".filter-error")), /Minimum messages/);
  edit("min_depth","0");
  await change("#apply-filters");
  assert.equal(calls.at(-1).url, url);
  assert.match(text(get("#chart-scale")), /matching queues/);
  get("#next").click();
  await render();
  assert.equal(calls.at(-1).url, url+"&after=more");
  await change('[aria-label="Remove Topic filter"]');
  assert.equal(calls.at(-1).url, url.replace("topic=sales&",""));
  assert.equal(get("#previous"),null);
  await change("#clear");
  assert.equal(calls.at(-1).url, "./api/queues");
  assert.equal(get(".filter-tags"),null);
});

test("task filters preserve exact-ID timelines, dead letter no-match state and assignment topic shares", async t => {
  const { start, navigate, get, data, calls } = dashboard(t);
  data.set("./api/tasks?task_id=T7&status=failed&partition=0", { items: [{ ...summary, event: { status: "failed" }, leases: [] }], partitions:[0] });
  await start("#tasks?task_id=T7&status=failed&partition=0");
  assert.match(text(get(".timeline")), /failed/);
  assert.equal(get("#filter-partition").value,"0");
  data.set("./api/dead-letters?q=sku&state=missing", { items: [] });
  await navigate("#dead-letters?q=sku&state=missing");
  assert.match(text(get("#content")), /No matches/);
  data.set("./api/consumers?state=assigned&topic=stock&min_lag=1", { items: [], partition_counts: [{ partition:0, retained:50 },{ partition:1, retained:50 }],
    partition_counts_by_topic:{ stock:{ 0:2,1:6 } } });
  await navigate("#consumers?state=assigned&topic=stock&min_lag=1");
  assert.deepEqual(tubeWidths(get("#partition-bars")),["25%","75%"]);
  assert.equal(calls.at(-1).url,"./api/consumers?state=assigned&topic=stock&min_lag=1");
});

test("active input waits link Overview and queue deliveries to the current task and feedback", async t => {
  const { start, get, data, render, navigate, click } = dashboard(t);
  const waiting_input = { tasks: 1, deliveries: 2 };
  const work = { topic: "review.tasks", task_id: "T7", event_id: "start", offset: 12,
    event: { status: "queued" }, leases: [{ state: "deferred", group: "alpha", generation: 2 }],
    waits: [{ group: "alpha", deferrals: 2, eligible_at_ms: 10000, wake_on_control: true },
      { group: "beta", deferrals: 1, eligible_at_ms: 20000, wake_on_control: false },
      { group: "gamma", deferrals: 1, eligible_at_ms: 20000, wake_on_webhook: true },
      { group: "delta", deferrals: 1, eligible_at_ms: 20000, wake_on_webhook: true, wake_on_control: true }],
    latest_feedback: { topic: "review.feedback", event_id: "answer-1" } };
  const feedback = { topic: "review.feedback", task_id: "T7", event_id: "answer-1", offset: 13,
    event: { payload: { note: "<check>" } }, leases: [] };
  const results = { items: [work], waiting_input };
  data.set("./api/overview", { partitions: [0], stats: {}, samples: [], waiting_input });
  data.set("./api/tasks?activity=waiting", results);
  data.set("./api/tasks?task_id=T7", { items: [feedback, work], waiting_input });
  data.set("./api/tasks?task_id=T7&activity=feedback&topic=review.feedback", { items: [feedback], waiting_input });
  data.set("./api/queues", { items: [{ topic: work.topic, group: "alpha", queue_depth: 2,
    delayed: 2, waiting_input: 1 }], total_queue_depth: 2 });
  await start();
  assert.match(text(get(".wait-banner")), /1 task waiting for input 2 deferred deliveries/);
  await navigate(get(".wait-banner").hash);
  assert.match(text(get(".wait-details")), /alpha.*2 deferrals.*Feedback or cancellation.*Fallback.*beta.*Timer only.*Provider webhook.*Webhook, feedback or cancellation/);
  const receipt = get(".wait-details a").hash;
  await navigate(get(".waiting-list a").hash);
  assert.match(text(get(".timeline-summary")), /Waiting for input.*View 2 deferred deliveries/);
  assert.match(text(get(".timeline")), /Feedback.*answer-1.*queued.*Waiting for input.*Deferred/);
  await navigate(receipt);
  await click(".timeline", "Payload");
  assert.match(get("#detail").textContent, /<check>/);
  assert.equal(get("#detail check"), null);
  await navigate("#queues");
  assert.equal(get(".wait-link").hash, "#tasks?activity=waiting&topic=review.tasks&group=alpha");
  await navigate("#tasks?activity=waiting");
  data.set("./api/tasks?activity=waiting", { items: [], waiting_input: { tasks: 0, deliveries: 0 } });
  get("#refresh").click();
  await render();
  assert.equal(get(".wait-details"), null);
  assert.match(text(get("#content")), /No tasks are waiting/);
});

test("Bridge limits, wake usage and outcomes link to a scoped task without rendering private fields", async t => {
  const { start, get, data, render, navigate } = dashboard(t);
  const service = { service: "reports", group: "reports.workers", in_flight: 2, max_in_flight: 2,
    claims: 3, max_claims_per_minute: 12, wakes: 1, max_wakes_per_minute: 5, polling: 1,
    streaming: 1, approval: 0, reserved: 0, outcome_unknown: 1 };
  const job = { service: "reports", task_id: "T+7", phase: "polling", polls: 1, progress: 0,
    next_poll_ms: 1700000000000, deadline_ms: 1700000000001, job_id: "secret-handle" };
  const bridge = {
    services: [service, { ...service, service: "stream", outcome_unknown: 0,
      max_in_flight: null, max_claims_per_minute: null, max_wakes_per_minute: null }],
    items: [job, { service: "stream", task_id: "S", phase: "streaming", sequence: 3, text: "partial-reply" },
      { service: "reports", task_id: "E", phase: "outcome_unknown", request_key: "secret-key" }],
  };
  const summary = { partitions: [0], stats: {}, samples: [], bridge };
  data.set("./api/overview", summary);
  data.set("./api/tasks?task_id=T%2B7", { items: [], bridge: { items: [{ ...job, phase: "completed", polls: 2 }] } });
  await start();
  const card = text(get(".bridge"));
  assert.match(card, /Bridge services.*reports.workers.*2 \/ 2.*3 \/ 12.*1 \/ 5.*Unlimited.*Off/);
  assert.match(card, /Polling.*0%.*1 poll.*Event 3.*Outcome unknown.*Check the provider/);
  assert.doesNotMatch(card, /secret-|partial-reply/);
  assert.equal(get(".bridge a").hash, "#tasks?task_id=T%2B7");
  await navigate(get(".bridge a").hash);
  assert.match(text(get(".bridge")), /Bridge checkpoint.*reports.*Completed.*2 polls/);
  assert.doesNotMatch(text(get(".bridge")), /Open operations|Check the provider|secret-/);
  summary.bridge.items = [];
  await navigate("#overview");
  assert.doesNotMatch(text(get(".bridge")), /Open operations/);
  delete summary.bridge;
  get("#refresh").click();
  await render();
  assert.equal(get(".bridge"), null);
});

test("execution debugger freezes unfiltered pages, compares topics and never posts", async t => {
  const { data, get, calls, start, click, window, render } = dashboard(t);
  const row = (offset, topic, event) => ({
    task_id: "R 7", event_id: "e" + offset, topic, offset, leases: [],
    event: { task_id: "R 7", event_id: "e" + offset, ...event },
  });
  const first = row(5, "monthly.status", { status: "running", operation: "<secret>" });
  const vote = row(6, "monthly.feedback", { approved: true });
  const last = row(8, "monthly.status", { status: "completed", result: "ok" });
  first.leases.push({ group: "workers", generation: 3, state: "done" });
  const url = "./api/tasks?task_id=R+7";
  data.set(url + "&topic=monthly.status", { items: [last, first] });
  data.set(url, { items: [last, vote], next: 6 });
  data.set(url + "&before=6", { items: [first] });
  await start("#tasks?task_id=R+7&topic=monthly.status");
  await click(".listing", "Debug execution");
  assert.match(text(get("dialog")), /Event 1 of 3.*Offset 5.*<secret>.*Generation 3/);
  assert.equal(get("dialog secret"), null);
  const count = calls.length;
  await click(".execution", "Next");
  assert.match(text(get("dialog")), /monthly.feedback/);
  await click(".execution", "Next");
  assert.match(text(get("dialog")), /Changes since offset 5.*Before.*running.*After.*completed/);
  await click(".execution", "Replay");
  await click(".execution", "Pause");
  const slider = get(".execution input");
  slider.value = "2";
  slider.dispatchEvent(new window.Event("input", { bubbles: true }));
  await render();
  assert.match(text(get("dialog")), /Event 2 of 3/);
  assert.equal(calls.length, count);
  assert.ok(calls.every(c => !c.options.method || c.options.method === "GET"));
  await click("dialog", "");
  data.set(url, { items: [vote], next: 7 });
  await click(".listing", "Debug execution");
  assert.match(text(get("dialog")), /Invalid task cursor/);
});
