"use strict";

// Requests stay on the broker origin and work through a common URL prefix.
const pages = {
  overview: "Overview", queues: "Queues", tasks: "Task explorer",
  "dead-letters": "Dead letters", consumers: "Consumers",
};

function route(hash) {
  const [name, search] = hash.slice(1).split("?");
  const page = Object.hasOwn(pages, name) ? name : "overview";
  const task = page === "tasks" ? new URLSearchParams(search).get("task_id") : null;
  return { page, task: task || "" };
}

function taskUrl(task) {
  return task ? "#tasks?" + new URLSearchParams({ task_id: task }) : "#tasks";
}

function pageUrl({ page, task }, cursor) {
  const params = new URLSearchParams();
  if (task) params.set("task_id", task);
  if (cursor != null) params.set(page === "tasks" ? "before" : "after", cursor);
  return "./api/" + page + (params.size ? "?" + params : "");
}

function queueUrl(topic, group) {
  const segment = value => {
    if (!value || value === "." || value === "..") {
      throw new Error("This identifier cannot be used in a browser URL.");
    }
    return encodeURIComponent(value);
  };
  return `../topics/${segment(topic)}/work/${segment(group)}`;
}

function deadLetterUrl({ topic, group, offset }) {
  if (!Number.isSafeInteger(offset) || offset <= 0) {
    throw new Error("Cannot safely inspect this offset in a browser.");
  }
  return `${queueUrl(topic, group)}/dead-letters/${offset}`;
}

// Never post a rounded integer or silently redrive a newer generation than inspected.
function redriveRequest(item, detail) {
  const { generation, record } = detail;
  if (!Number.isSafeInteger(generation) || generation <= 0 || generation !== item.generation ||
      record.offset !== item.offset || record.event.task_id !== item.task_id ||
      record.event.event_id !== item.event_id) {
    throw new Error("This dead letter changed. Close the dialog and refresh the list.");
  }
  return [deadLetterUrl(item) + "/redrive", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ generation }),
  }];
}

async function request(url, options = {}, send = fetch) {
  const response = await send(url, {
    mode: "same-origin", cache: "no-store", redirect: "error",
    signal: AbortSignal.timeout(15_000), ...options,
  });
  const result = await response.json().catch(() => null);
  if (!response.ok) {
    throw new Error(`HTTP ${response.status} · ${result?.error || response.statusText || "Request failed"}`);
  }
  if (!result || typeof result !== "object") throw new Error("Expected a JSON broker response.");
  return result;
}

// A slower earlier page request must never overwrite a new search or selection.
function latestRequest(send) {
  let current;
  return async url => {
    current?.abort();
    const token = current = new AbortController();
    const timeout = setTimeout(() => token.abort(), 15_000);
    try {
      const data = await send(url, { signal: token.signal });
      if (token === current) return data;
    } catch (error) {
      if (token === current) throw error;
    } finally {
      clearTimeout(timeout);
    }
  };
}

const decimal = new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 });
const num = value => Number.isFinite(value) ? decimal.format(value) : "—";
const ms = value => Number.isFinite(value) ? num(value) + " ms" : "—";
const clock = timestamp => new Date(timestamp).toLocaleTimeString();
const date = timestamp => timestamp == null ? "Unknown time" : new Date(timestamp).toLocaleString();

function bytes(value) {
  if (!Number.isFinite(value)) return "—";
  const units = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
  let i = 0;
  while (value >= 1024 && i < units.length - 1) { value /= 1024; i++; }
  return num(value) + " " + units[i];
}

function age(value) {
  if (value == null) return "—";
  if (value < 1000) return ms(value);
  if (value < 60_000) return Math.floor(value / 1000) + "s";
  const minutes = Math.floor(value / 60_000);
  if (minutes < 60) return minutes + "m";
  if (minutes < 1440) return Math.floor(minutes / 60) + "h " + minutes % 60 + "m";
  return Math.floor(minutes / 1440) + "d " + Math.floor(minutes / 60) % 24 + "h";
}

function aggregate(samples, count, latency) {
  let events = 0, measured = 0, elapsed = 0;
  for (const sample of samples) {
    events += sample[count];
    if (sample[latency] != null) {
      measured += sample[count];
      elapsed += sample[latency] * sample[count];
    }
  }
  return {
    rate: samples.length ? events / samples.length : null,
    mean: measured ? elapsed / measured : null,
  };
}

// Use text nodes for every broker-provided value, including identifiers and errors.
const $ = selector => document.querySelector(selector);
function el(tag, attrs, ...children) {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(attrs)) node.setAttribute(key, value);
  node.append(...children);
  return node;
}

function action(label, click, style = "") {
  const button = el("button", { class: style, type: "button" }, label);
  button.addEventListener("click", click);
  return button;
}

function table(headers, rows) {
  return el("div", { class: "scroll" },
    el("table", {},
      el("thead", {}, el("tr", {}, ...headers.map(h => el("th", { scope: "col" }, h)))),
      el("tbody", {}, ...rows.map(row => el("tr", {}, ...row.map((cell, i) =>
        el("td", { "data-label": headers[i] }, cell)))))));
}

function facts(pairs) {
  return pairs.map(([key, value]) => el("div", {}, el("dt", {}, key), el("dd", {}, value)));
}

function badge(text, tone = "") {
  return el("span", { class: "badge " + tone }, text);
}

function identity(first, second) {
  return el("div", { class: "identity" }, el("strong", {}, first), el("small", {}, second));
}

function drawGraph(samples, latency) {
  const canvas = $("#chart");
  const { clientWidth: width, clientHeight: height } = canvas;
  if (!width || !height) return;
  const ratio = window.devicePixelRatio || 1;
  canvas.width = width * ratio;
  canvas.height = height * ratio;
  const ctx = canvas.getContext("2d");
  ctx.scale(ratio, ratio);
  const keys = latency ? ["publish_ms", "claim_ms"] : ["publishes", "claims"];
  const peak = Math.max(0, ...samples.flatMap(s => keys.map(k => s[k] ?? 0)));
  const max = latency && peak < 1 ? 1 : Math.max(4, Math.ceil(peak / 4) * 4);
  ctx.font = "11px system-ui";
  ctx.fillStyle = "#576875";
  ctx.textAlign = "right";
  const left = Math.max(32, ctx.measureText(num(max)).width + 12);
  const right = width - 12;
  const y = v => height - 26 - v / max * (height - 38);
  const x = seconds => right - seconds / 60 * (right - left);
  for (let i = 0; i <= 4; i++) {
    const value = max * i / 4;
    ctx.fillText(num(value), left - 9, y(value) + 3);
    ctx.fillStyle = "#e1e7e9";
    ctx.fillRect(left, y(value), right - left, 1);
    ctx.fillStyle = "#576875";
  }
  ctx.textAlign = "center";
  for (let seconds = 0; seconds <= 60; seconds += 15) {
    ctx.fillText(seconds ? `−${seconds}s` : "Now", x(seconds), height - 5);
  }
  if (!samples.length) return;
  const end = samples.at(-1).at_ms / 1000 + 1;
  for (const [i, key] of keys.entries()) {
    ctx.strokeStyle = ctx.fillStyle = i ? "#7051bd" : "#00786e";
    ctx.lineWidth = 2;
    ctx.lineJoin = "round";
    ctx.setLineDash(i ? [5, 3] : []);
    ctx.beginPath();
    let previous;
    for (const sample of samples) {
      const value = sample[key];
      if (value == null) continue;
      const px = x(end - sample.at_ms / 1000);
      const py = y(value);
      if (previous === sample.at_ms - 1000) ctx.lineTo(px, py);
      else ctx.moveTo(px, py);
      if (latency || samples.length === 1) ctx.fillRect(px - 2, py - 2, 4, 4);
      previous = sample.at_ms;
    }
    ctx.stroke();
  }
}

function overview(data, latency) {
  const { samples, stats } = data;
  const text = (id, value) => { $("#" + id).textContent = value; };
  const publish = aggregate(samples, "publishes", "publish_ms");
  const claim = aggregate(samples, "claims", "claim_ms");
  text("publish-rate", num(publish.rate));
  text("claim-rate", num(claim.rate));
  text("publish-latency", publish.mean == null ? "No publishes" : ms(publish.mean) + " mean latency");
  text("claim-latency", claim.mean == null ? "No claims" : ms(claim.mean) + " mean latency");
  text("leases", num(data.active_leases));
  text("waiting", num(data.waiting_workers) + " waiting for work");
  text("free", bytes(stats.free_bytes));
  const low = stats.free_bytes < stats.disk_reserve_bytes;
  $("#reserve").classList.toggle("low", low);
  text("reserve", (low ? "Below reserve of " : "Reserve ") + bytes(stats.disk_reserve_bytes));
  const total = stats.raw_journal_bytes + stats.packed_journal_bytes;
  text("journal", bytes(total));
  text("share", total ? num(100 * stats.packed_journal_bytes / total) + "% packed" : "No journal data");
  $("#packed-share").value = total ? stats.packed_journal_bytes / total : 0;
  $("#packed-share").hidden = !total;
  $("#storage").replaceChildren(...facts([
    ["Raw journal", bytes(stats.raw_journal_bytes)], ["Packed journal", bytes(stats.packed_journal_bytes)],
    ["Archive pending", num(stats.archive_pending_records)], ["Retired segments", num(stats.retired_segments)],
  ]));
  $("#broker").replaceChildren(...facts([
    ["Version", data.version], ["Uptime", age(data.uptime_s * 1000)],
    ["Partitions", num(data.partitions.length)], ["Published", num(data.published_total)],
    ["Payload reads", num(stats.payload_reads)], ["Recovered frames", num(stats.recovered_frames)],
  ]));
  text("window", samples.length ? `Last ${samples.length}s` : "Waiting for first sample");
  text("unit", latency ? "Mean ms" : "Events/s");
  $("#samples").disabled = !samples.length;
  $("#latency").setAttribute("aria-pressed", String(latency));
  $("#throughput").setAttribute("aria-pressed", String(!latency));
  drawGraph(samples, latency);
}

function openDialog(title, ...children) {
  $("#dialog-title").textContent = title;
  $("#detail").replaceChildren(...children);
  $("dialog").showModal();
}

function sampleTable(samples) {
  openDialog("Traffic by second", table(
    ["Time", "Publishes", "Mean publish", "Claims", "Mean claim"],
    [...samples].reverse().map(s => [
      clock(s.at_ms), num(s.publishes), ms(s.publish_ms), num(s.claims), ms(s.claim_ms),
    ])));
}

function inspectQueue(topic = "", group = "") {
  const field = (label, value) => el("label", {}, label, el("input", {
    value, required: "", maxlength: 256, autocomplete: "off",
  }));
  const submit = el("button", { class: "primary" }, "Load statistics");
  const form = el("form", { class: "lookup" }, field("Topic", topic), field("Work group", group), submit);
  const result = el("div", { role: "status" });
  form.addEventListener("submit", async event => {
    event.preventDefault();
    for (const control of form.elements) control.disabled = true;
    result.textContent = "Loading statistics…";
    try {
      const url = queueUrl(form.elements[0].value, form.elements[1].value);
      const data = await request(url + "/stats");
      result.replaceChildren(el("dl", {}, ...facts([
        ["Queue depth", num(data.queue_depth)], ["Ready", num(data.ready)],
        ["Oldest ready", age(data.oldest_ready_age_ms)], ["Leased", num(data.leased)],
        ["Delayed", num(data.delayed)], ["Dead letters", num(data.dead_lettered)],
        ["Expired leases", num(data.expired_leases)],
        ["Expired lease redeliveries", num(data.expired_lease_redeliveries_total)],
        ["Retries in the last minute", num(data.retries_per_minute)],
        ["Retries since startup", num(data.retries_total)],
      ])));
    } catch (error) {
      result.textContent = error.message;
    } finally {
      for (const control of form.elements) control.disabled = false;
    }
  });
  openDialog("Inspect queue", form, result);
  if (topic && group) form.requestSubmit();
}

function payload(event) {
  return el("pre", { tabindex: 0 }, JSON.stringify(event, null, 2));
}

async function inspectDeadLetter(item, refresh) {
  const content = el("div", { role: "status" }, "Loading original event…");
  openDialog("Dead letter", el("dl", {}, ...facts([
    ["Topic", item.topic], ["Work group", item.group], ["Task", item.task_id],
    ["Offset", item.offset], ["Generation", item.generation],
    ["Failure reason", item.reason || "No reason supplied"],
  ])), content);
  try {
    const detail = await request(deadLetterUrl(item));
    const args = redriveRequest(item, detail);
    const controls = el("div", { class: "actions" });
    const note = el("p", {});
    const start = action("Redrive…", () => {
      note.textContent = `Requeue ${item.task_id} in ${item.topic} for ${item.group}? A worker can take this task immediately.`;
      const cancel = action("Cancel", () => {
        note.textContent = "";
        controls.replaceChildren(start);
        start.focus();
      });
      const confirm = action("Confirm redrive", async () => {
        const dialog = $("dialog");
        cancel.disabled = confirm.disabled = $("#close").disabled = true;
        note.textContent = "Requeuing…";
        try {
          const receipt = await request(...args);
          if (receipt.ok !== true) throw new Error("Missing redrive receipt.");
          dialog.close();
          refresh(`Redrive accepted for ${item.task_id} in ${item.group}.`);
        } catch (error) {
          note.textContent = `${error.message} Verify the queue or retry the same generation.`;
        } finally {
          cancel.disabled = confirm.disabled = $("#close").disabled = false;
        }
      }, "primary");
      controls.replaceChildren(cancel, confirm);
      cancel.focus();
    }, "primary");
    controls.append(start);
    content.replaceChildren(el("h3", {}, "Original event"), payload(detail.record.event), note, controls);
  } catch (error) {
    content.textContent = error.message;
  }
}

function taskLink(task) {
  return el("a", { href: taskUrl(task) }, task);
}

function queueRows(items) {
  return table(["Topic / group", "Depth", "Ready", "Leased", "Delayed", "Dead", "Oldest ready", "Retries/min"],
    items.map(q => [
      identity(action(q.topic, () => inspectQueue(q.topic, q.group), "plain"), q.group),
      num(q.queue_depth), num(q.ready), num(q.leased), num(q.delayed),
      q.dead_lettered ? badge(num(q.dead_lettered), "warn") : "0",
      age(q.oldest_ready_age_ms), num(q.retries_per_minute),
    ]));
}

function consumerRows(items) {
  return table(["Topic / group", "Partition", "Assigned to", "Lease expires", "Checkpoint", "Latest", "Lag"],
    items.map(c => [
      identity(c.topic, c.group), c.partition ?? "All",
      !c.managed ? "Manual" : c.member_id == null ? badge("Unassigned", "warn")
        : identity(c.member_id, `Assignment ${c.assignment_epoch}`),
      c.lease_until_ms == null ? "—" : date(c.lease_until_ms),
      c.checkpoint, c.latest_offset ?? "—",
      c.retention_gap ? identity(num(c.lag), badge("Retention gap", "warn")) : num(c.lag),
    ]));
}

function deadRows(items, refresh) {
  return table(["Task", "Topic / group", "Reason", "Partition", "Offset", "Generation", "Action"],
    items.map(d => [
      taskLink(d.task_id), identity(d.topic, d.group), d.reason || "No reason supplied",
      d.partition ?? 0, d.offset, d.generation, action("Inspect", () => inspectDeadLetter(d, refresh)),
    ]));
}

function statusBadge(event) {
  const status = event?.status;
  if (typeof status !== "string" || !status) return badge("Event");
  return badge(status, status === "completed" ? "ok" : ["failed", "cancelled"].includes(status) ? "warn" : "");
}

function taskRows(items) {
  return table(["Task", "Topic", "Status", "Partition", "Offset", "Accepted"],
    items.map(t => [
      taskLink(t.task_id), t.topic, statusBadge(t.event), t.partition ?? 0,
      t.offset, date(t.accepted_at_ms),
    ]));
}

function leaseRow(lease) {
  const label = { pending: "Leased", done: "Settled", dead: "Dead letter", retry: "Retry" }[lease.state];
  const when = lease.state === "pending" ? "Lease deadline" : "Retry eligible";
  const deadline = ["pending", "retry"].includes(lease.state) && lease.visible_at_ms
    ? ` · ${when} ${date(lease.visible_at_ms)}` : "";
  return el("li", {},
    badge(label || lease.state, lease.state === "dead" ? "warn" : ""),
    el("span", {}, `${lease.group} · Generation ${lease.generation}`),
    el("small", {}, date(lease.at_ms) + deadline),
    ...(lease.reason ? [el("small", {}, lease.reason)] : []));
}

function timeline(items) {
  return el("ol", { class: "timeline" }, ...items.map(t => {
    const heading = el("div", { class: "row" },
      identity(t.topic, date(t.accepted_at_ms)), statusBadge(t.event));
    const event = el("div", { class: "row" },
      el("span", {}, `${t.event_id} · Offset ${t.offset} · Partition ${t.partition ?? 0}`),
      action("Payload", () => openDialog("Event payload", payload(t.event)), "plain"));
    const entry = el("li", {}, heading, event);
    if (t.leases.length) entry.append(el("ol", { "aria-label": "Lease history" }, ...t.leases.map(leaseRow)));
    return entry;
  }));
}

const listTitles = {
  queues: "Work groups", consumers: "Stream assignments",
  "dead-letters": "Waiting for review", tasks: "Recent events",
};
const emptyMessages = {
  queues: "No work groups found. Inspect a topic and group directly or wait for a worker to claim a task.",
  consumers: "No stream subscriptions found. Stream groups appear after a reader joins or saves progress.",
  "dead-letters": "No dead letters to review.",
  tasks: "No retained events found. Publish a task to start a timeline.",
};

function listing(view, data, page, refresh) {
  const { items, next } = data;
  const focused = $("#content").contains(document.activeElement)
    ? [...$("#content").querySelectorAll("button,a")].indexOf(document.activeElement) : -1;
  let body;
  if (!items.length) {
    const message = page > 1 ? "No more results on this page."
      : view.task ? "No retained events found for this task ID." : emptyMessages[view.page];
    body = el("p", { class: "empty" }, message);
  } else if (view.page === "queues") body = queueRows(items);
  else if (view.page === "consumers") body = consumerRows(items);
  else if (view.page === "dead-letters") body = deadRows(items, refresh);
  else body = view.task ? timeline(items) : taskRows(items);
  $("#content").replaceChildren(body);
  $("#list-title").textContent = view.task ? `Timeline · ${view.task}` : listTitles[view.page];
  $("footer").hidden = page === 1 && next == null;
  $("#page").textContent = `Page ${page}`;
  $("#previous").disabled = page === 1;
  $("#next").disabled = next == null;
  if (focused >= 0) $("#content").querySelectorAll("button,a")[focused]?.focus({ preventScroll: true });
}

function init() {
  let view, data, timer;
  let latency = false, paused = false;
  const cursors = [null];
  const fetchPage = latestRequest(request);
  const dialog = $("dialog");

  function schedule() {
    clearTimeout(timer);
    if (!paused && !document.hidden && !dialog.open) {
      timer = setTimeout(() => { if (!dialog.open) load(); }, 5000);
    }
  }

  function pollIndicator() {
    const stale = !$("#error").hidden;
    $("#poll-label").textContent = paused ? "Paused" : stale ? "Retry · 5s" : "Live · 5s";
    $("#poll").classList.toggle("paused", paused);
    $("#poll").classList.toggle("stale", stale && !paused);
  }

  function message(selector, text = "") {
    $(selector).hidden = !text;
    $(selector).textContent = text;
    if (selector === "#error") pollIndicator();
  }

  async function load() {
    clearTimeout(timer);
    $("#refresh").disabled = true;
    $("#loading").hidden = !!data;
    try {
      const result = await fetchPage(pageUrl(view, cursors.at(-1)));
      if (!result) return;
      $("#overview").hidden = view.page !== "overview";
      if (view.page === "overview") overview(result, latency);
      else listing(view, result, cursors.length, notice => {
        message("#notice", notice);
        load();
      });
      data = result;
      $("#updated").textContent = "Updated " + clock(Date.now());
      message("#error");
    } catch (error) {
      const hint = data ? "Showing the last successful update." : "Use Refresh to retry.";
      message("#error", `${error.message} ${hint}`);
    }
    $("#loading").hidden = true;
    $("#refresh").disabled = false;
    schedule();
  }

  function resetPage() {
    window.scrollTo(0, 0);
    data = null;
    $("#content").replaceChildren();
    $("footer").hidden = true;
    $("#updated").textContent = "";
    message("#notice");
    message("#error");
    load();
  }

  function navigate() {
    if (dialog.open) dialog.close();
    view = route(location.hash);
    cursors.length = 1;
    document.title = pages[view.page] + " · Spooltail";
    $("#title").textContent = pages[view.page];
    for (const link of document.querySelectorAll("nav a")) {
      if (link.hash === "#" + view.page) link.setAttribute("aria-current", "page");
      else link.removeAttribute("aria-current");
    }
    $("#browser").hidden = view.page === "overview";
    $("#overview").hidden = true;
    $("#list-title").textContent = listTitles[view.page] || "";
    $("#lookup").hidden = view.page !== "queues";
    $("#search").hidden = view.page !== "tasks";
    $("#task-id").value = view.task;
    $("#clear").hidden = !view.task;
    resetPage();
  }

  $("#host").textContent = location.host;
  $(".skip").onclick = event => {
    event.preventDefault();
    $("main").focus();
  };
  $("#refresh").onclick = () => { message("#notice"); load(); };
  $("#poll").onclick = () => {
    paused = !paused;
    $("#poll").title = paused ? "Resume automatic refresh" : "Pause automatic refresh";
    $("#poll").setAttribute("aria-label", $("#poll").title);
    pollIndicator();
    $("#poll use").setAttribute("href", paused ? "#i-play" : "#i-pause");
    if (paused) schedule();
    else load();
  };
  $("#close").onclick = () => dialog.close();
  dialog.addEventListener("cancel", event => {
    if ($("#close").disabled) event.preventDefault();
  });
  dialog.addEventListener("close", schedule);
  $("#lookup").onclick = () => inspectQueue();
  $("#search").onsubmit = event => {
    event.preventDefault();
    const hash = taskUrl($("#task-id").value);
    if (location.hash === hash) navigate();
    else location.hash = hash;
  };
  $("#previous").onclick = () => { cursors.pop(); resetPage(); };
  $("#next").onclick = () => { cursors.push(data.next); resetPage(); };
  $("#samples").onclick = () => sampleTable(data.samples);
  for (const id of ["throughput", "latency"]) {
    $("#" + id).onclick = () => {
      latency = id === "latency";
      overview(data, latency);
    };
  }
  new ResizeObserver(() => {
    if (view.page === "overview" && data) drawGraph(data.samples, latency);
  }).observe($("#chart"));
  document.addEventListener("visibilitychange", () => {
    if (!document.hidden && !paused && !dialog.open) load();
    else schedule();
  });
  window.addEventListener("hashchange", navigate);
  navigate();
}

if (typeof document !== "undefined") init();
if (typeof module !== "undefined") {
  module.exports = {
    route, taskUrl, pageUrl, queueUrl, deadLetterUrl, redriveRequest, request,
    latestRequest, bytes, age, aggregate, init,
  };
}
