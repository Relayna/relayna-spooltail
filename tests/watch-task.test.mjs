import assert from "node:assert/strict";
import test from "node:test";
import example from "../examples/watch-task.js";

const { watchTask } = example;

function browser(t, latest, status = 200) {
  const requests = [], streams = [], statuses = [], gaps = [], errors = [];
  const original = { fetch: globalThis.fetch, EventSource: globalThis.EventSource };
  t.after(() => Object.assign(globalThis, original));
  globalThis.fetch = async (path, options) => {
    requests.push(path);
    assert.equal(options.cache, "no-store");
    return Response.json({ event: latest }, { status });
  };
  globalThis.EventSource = class extends EventTarget {
    static CLOSED = 2;
    readyState = 1;
    constructor(path) {
      super();
      this.path = path;
      streams.push(this);
    }
    close() { this.readyState = 2; }
    send(name, data) {
      this.dispatchEvent(new MessageEvent(name, { data: JSON.stringify(data) }));
    }
  };
  const options = {
    onStatus: event => statuses.push(event),
    onGap: gap => gaps.push(gap),
    onError: error => errors.push(error),
  };
  return { requests, streams, statuses, gaps, errors, options };
}

test("a saved completion is restored without reopening an empty stream", async t => {
  const done = { event_id: "final", status: "Completed" };
  const b = browser(t, done);
  const stop = await watchTask("status", "T7", { ...b.options, after: "final" });
  assert.deepEqual(b.requests, ["/topics/status/tasks/T7/latest"]);
  assert.deepEqual(b.statuses, [done]);
  assert.equal(b.streams.length, 0);
  stop();
});

test("a newer terminal result does not skip intervening statuses on resume", async t => {
  const done = { event_id: "final", status: "failed" };
  const b = browser(t, done);
  await watchTask("a/b", "T#7", { ...b.options, after: "a +&" });
  const [source] = b.streams;
  assert.equal(source.path, "/topics/a%2Fb/tasks/T%237/events?after=a%20%2B%26");
  const progress = { event_id: "next", status: "running" };
  source.send("status", progress);
  assert.equal(source.readyState, 1);
  source.send("status", done);
  assert.deepEqual(b.statuses, [progress, done]);
  assert.equal(source.readyState, EventSource.CLOSED);
});

test("a gap closes the stream even when no retained records remain", async t => {
  const b = browser(t, null, 404);
  await watchTask("status", "T7", { ...b.options, after: "expired" });
  const [source] = b.streams;
  source.send("gap", { earliest_event_id: null });
  assert.equal(source.readyState, EventSource.CLOSED);
  assert.deepEqual(b.gaps, [{ earliest_event_id: null }]);
  assert.deepEqual(b.statuses, []);
});

test("disconnect preserves the same EventSource for native cursor recovery", async t => {
  const b = browser(t);
  const stop = await watchTask("status", "T7", b.options);
  const [source] = b.streams;
  assert.equal(source.path, "/topics/status/tasks/T7/events");
  assert.deepEqual(b.requests, []);
  source.send("status", { event_id: "before", status: "running" });
  source.readyState = 0; // CONNECTING
  source.dispatchEvent(new Event("error"));
  assert.equal(source.readyState, 0);
  assert.equal(b.streams.length, 1);
  assert.deepEqual(b.errors, []);
  source.readyState = 1;
  source.send("status", { event_id: "after", status: "cancelled" });
  assert.deepEqual(b.statuses.map(event => event.event_id), ["before", "after"]);
  assert.equal(source.readyState, EventSource.CLOSED);
  stop();
});

test("broker errors close the stream, fatal connection errors surface", async t => {
  const b = browser(t);
  await watchTask("status", "T7", b.options);
  b.streams[0].send("error", { error: "read failed" });
  assert.equal(b.streams[0].readyState, EventSource.CLOSED);
  assert.deepEqual(b.errors, [{ error: "read failed" }]);
  await watchTask("status", "T7", b.options);
  b.streams[1].close();
  b.streams[1].dispatchEvent(new Event("error"));
  assert.match(b.errors[1].message, /closed/);
});

test("invalid path segments and failed latest reads never open a stream", async t => {
  const b = browser(t, null, 503);
  await assert.rejects(watchTask("status", ".."), /Invalid path segment/);
  await assert.rejects(watchTask("status", "T7", { after: "x" }), /HTTP 503/);
  assert.equal(b.streams.length, 0);
});
