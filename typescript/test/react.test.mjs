import assert from "node:assert/strict";
import test from "node:test";
import { JSDOM } from "jsdom";
import { act, createElement } from "react";
import { createRoot } from "react-dom/client";
import { useTask, useTaskHistory } from "@relayna/spooltail/react";

test("React hooks discard late pages and close streams on navigation and unmount", async (t) => {
  const dom = new JSDOM("<div id='root'></div>");
  globalThis.window = dom.window;
  globalThis.document = window.document;
  globalThis.IS_REACT_ACT_ENVIRONMENT = true;
  const root = createRoot(document.querySelector("#root"));
  t.after(() => dom.window.close());
  const signals = [],
    updates = [];
  let release;
  const pending = new Promise((resolve) => (release = resolve));
  const record = (id, status) => ({ offset: 1, event: { task_id: id, event_id: "one", status } });
  const client = {
    async latest(topic, id, signal) {
      signals.push(signal);
      if (id === "error") throw new Error("broker unavailable");
      return record(id, id === "end" ? "completed" : "running");
    },
    async *watch(topic, id, { after, signal }) {
      assert.equal(after, "one");
      signals.push(signal);
      yield { ...record(id, "waiting").event, event_id: "two" };
      await new Promise((resolve) => signal.addEventListener("abort", resolve, { once: true }));
    },
    async history(topic, id, { signal }) {
      signals.push(signal);
      if (id === "old") await pending;
      if (id === "error") throw new Error("gap");
      return [record(id, "running")];
    },
  };
  function Task({ id }) {
    const live = useTask(client, "status", id);
    const history = useTaskHistory(client, "status", id);
    updates.push({ id, live, history });
    return null;
  }
  const show = (id) => act(async () => root.render(createElement(Task, { id })));
  await show("old");
  assert.equal(updates.at(-1).live.data.status, "waiting");
  const first = [...signals];
  await show("end");
  assert.ok(first.every((signal) => signal.aborted));
  await act(async () => release());
  assert.equal(updates.at(-1).live.data.status, "completed");
  assert.ok(
    updates
      .filter((u) => u.id === "end")
      .every((u) => u.live.data?.task_id !== "old" && u.history.data[0]?.event.task_id !== "old"),
  );
  await show("error");
  assert.equal(updates.at(-1).history.error.message, "gap");
  assert.equal(updates.at(-1).live.error.message, "broker unavailable");
  await show("last");
  await act(async () => root.unmount());
  assert.ok(signals.every((signal) => signal.aborted));
});
