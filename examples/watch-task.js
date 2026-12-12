"use strict";

// Run in a browser on the broker's origin. See watch-task.md.
async function watchTask(topic, task, {
  after, onStatus = console.log, onGap = console.warn, onError = console.error,
} = {}) {
  function segment(value) {
    if (typeof value !== "string" || !value || value === "." || value === "..") {
      throw new Error("Invalid path segment");
    }
    return encodeURIComponent(value);
  }
  const path = `/topics/${segment(topic)}/tasks/${segment(task)}`;
  const terminal = event => typeof event.status === "string"
    && /^(completed|failed|cancelled)$/i.test(event.status);

  if (after != null) {
    // A stream resumed at its atomic completion can end after just "ready".
    const latest = await fetch(`${path}/latest`, { cache: "no-store" });
    if (latest.ok) {
      const { event } = await latest.json();
      if (event.event_id === after && terminal(event)) {
        onStatus(event);
        return () => {};
      }
    } else if (latest.status !== 404) {
      throw new Error(`Cannot read latest status (HTTP ${latest.status})`);
    }
  }

  const cursor = after == null ? "" : `?after=${encodeURIComponent(after)}`;
  const source = new EventSource(`${path}/events${cursor}`);
  const stop = () => source.close();
  source.addEventListener("status", message => {
    const event = JSON.parse(message.data);
    if (terminal(event)) stop();
    onStatus(event);
  });
  source.addEventListener("gap", message => {
    stop();
    onGap(JSON.parse(message.data));
  });
  source.addEventListener("error", message => {
    // Let the browser retry transient disconnects with Last-Event-ID.
    if (message.data != null) {
      stop();
      onError(JSON.parse(message.data));
    } else if (source.readyState === EventSource.CLOSED) {
      onError(new Error("Event stream closed"));
    }
  });
  return stop;
}

if (typeof module !== "undefined") module.exports = { watchTask };
