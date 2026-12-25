import { useEffect, useState } from "react";
import { isTerminal, type SpooltailClient, type TaskEvent, type TaskRecord } from "./index.js";

type Source = { client: SpooltailClient; topic: string; task: string; after?: string };
type State<T> = { data: T; loading: boolean; error: unknown };
type Snapshot<T> = State<T> & { source: Source };

// A render can switch identities before cleanup runs. Never show a previous
// task's data or error under the new heading, even for one render.
function select<T>(snapshot: Snapshot<T> | undefined, source: Source, initial: T): State<T> {
  const old = snapshot?.source;
  if (
    snapshot &&
    old &&
    old.client === source.client &&
    old.topic === source.topic &&
    old.task === source.task &&
    old.after === source.after
  ) {
    const { data, loading, error } = snapshot;
    return { data, loading, error };
  }
  return { data: initial, loading: true, error: null };
}

/** Live status for one task. A null event with loading=false means caught up. */
export function useTask<E extends TaskEvent = TaskEvent>(
  client: SpooltailClient,
  topic: string,
  task: string,
  after?: string,
) {
  const [snapshot, set] = useState<Snapshot<E | null>>();
  useEffect(() => {
    const source = { client, topic, task, after };
    const controller = new AbortController();
    const signal = controller.signal;
    let data: E | null = null;
    const update = (error: unknown = null) => {
      if (!signal.aborted) set({ source, loading: false, error, data });
    };
    async function follow() {
      const latest = await client.latest<E>(topic, task, signal);
      if (after === undefined || latest?.event.event_id === after) {
        data = latest?.event ?? null;
        update();
        if (data && isTerminal(data)) return;
      }
      for await (const event of client.watch<E>(topic, task, {
        after: data?.event_id ?? after,
        signal,
      })) {
        data = event;
        update();
      }
      update();
    }
    follow().catch(update);
    return () => controller.abort();
  }, [client, topic, task, after]);
  return select(snapshot, { client, topic, task, after }, null);
}

/** One bounded page. Pass the last event ID back as after to load the next. */
export function useTaskHistory<E extends TaskEvent = TaskEvent>(
  client: SpooltailClient,
  topic: string,
  task: string,
  after?: string,
) {
  const [snapshot, set] = useState<Snapshot<TaskRecord<E>[]>>();
  useEffect(() => {
    const source = { client, topic, task, after };
    const controller = new AbortController();
    const signal = controller.signal;
    client.history<E>(topic, task, { after, signal }).then(
      (data) => {
        if (!signal.aborted) set({ source, data, loading: false, error: null });
      },
      (error) => {
        if (!signal.aborted) set({ source, data: [], loading: false, error });
      },
    );
    return () => controller.abort();
  }, [client, topic, task, after]);
  return select(snapshot, { client, topic, task, after }, []);
}
