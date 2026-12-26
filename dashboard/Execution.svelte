<script>
  import { onMount } from "svelte";
  import { replay } from "../typescript/src/replay.ts";
  import { request, pageUrl, date } from "./model.mjs";
  import Button from "./ui/Button.svelte";
  import Badge from "./ui/Badge.svelte";

  let { task } = $props();
  let frames = $state.raw([]);
  let error = $state("");
  let partial = $state(false);
  let index = $state(0);
  let frame = $derived(frames[index]);
  let current = $derived(frame?.record);
  let playing = $state(false);
  const label = row => typeof row.event.status === "string" ? row.event.status : row.event_id;
  const format = (event, key) => Object.hasOwn(event ?? {}, key) ? JSON.stringify(event[key], null, 2) : "—";

  // Fetch the task independently of list filters. The first page sets the
  // upper offset. New commits cannot enter older pages during capture.
  async function capture(signal) {
    const rows = [];
    let before = null;
    let budget = 8 * 1024 * 1024;
    do {
      const page = await request(pageUrl({ page: "tasks", task }, before), { signal });
      if (!Array.isArray(page.items)) throw new Error("Invalid task page.");
      for (const row of page.items) {
        if (row.event?.task_id !== task || row.task_id !== task ||
            (rows.length && row.offset >= rows.at(-1).offset)) throw new Error("Task history changed. Reopen the debugger.");
        budget -= JSON.stringify(row).length;
        if (budget < 0 || rows.length >= 256) {
          partial = true;
          break;
        }
        rows.push(row);
      }
      if (partial || page.next == null) break;
      if (!page.items.length || page.next !== rows.at(-1).offset) throw new Error("Invalid task cursor.");
      before = page.next;
    } while (!signal.aborted);
    if (!rows.length) throw new Error("No retained events to replay.");
    frames = replay(rows);
  }

  onMount(() => {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 30000);
    capture(controller.signal).catch(e => error = e.message).finally(() => clearTimeout(timer));
    return () => controller.abort();
  });

  function select(i) {
    playing = false;
    index = i;
  }

  $effect(() => {
    if (!playing) return;
    if (index === frames.length - 1) {
      playing = false;
      return;
    }
    const timer = setTimeout(() => index++, 1200);
    return () => clearTimeout(timer);
  });
</script>

<div class="execution">
  <div class="row"><strong>{task}</strong><Badge>Read-only replay</Badge></div>
  {#if error}
    <p role="alert">{error}</p>
  {:else if !current}
    <p role="status">Loading retained events…</p>
  {:else}
    <p>Frozen history across all topics. Earlier events may have expired. Playback never runs workers.</p>
    {#if partial}<p class="limited">Showing the newest {frames.length} events within the capture limit.</p>{/if}
    <div class="transport">
      <div class="row">
        <Button variant="outline" size="sm" disabled={!index} onclick={() => select(index - 1)}>Previous</Button>
        <Button size="sm" disabled={frames.length === 1} onclick={() => {
          if (index === frames.length - 1) index = 0;
          playing = !playing;
        }}>{playing ? "Pause" : index === frames.length - 1 ? "Replay" : "Play"}</Button>
        <Button variant="outline" size="sm" disabled={index === frames.length - 1} onclick={() => select(index + 1)}>Next</Button>
      </div>
      <input type="range" aria-label="Event position" min="1" max={frames.length} value={index + 1}
        oninput={e => select(e.currentTarget.valueAsNumber - 1)} />
      <div class="row"><strong>Event {index + 1} of {frames.length}</strong><small>Offset {current.offset} · Partition {current.partition ?? 0}</small></div>
    </div>
    <div aria-live="polite">
      <div class="row"><h3>{label(current)}</h3><small>{date(current.accepted_at_ms)}</small></div>
      <div>{current.topic} · {current.event_id}</div>
      {#if typeof current.event.operation === "string"}<p>Operation · {current.event.operation}</p>{/if}
    </div>
    <h4>{frame.previous ? "Changes since offset " + frame.previous.offset + " on this topic" : "First captured event on this topic"}</h4>
    {#if frame.changes.length}
      {#each frame.changes as key (current.offset + ":" + key)}
        <details>
          <summary>{key}</summary>
          {#if frame.previous}<small>Before</small><pre>{format(frame.previous.event, key)}</pre>{/if}
          <small>After</small><pre>{format(current.event, key)}</pre>
        </details>
      {/each}
    {:else}<small>No field changes</small>{/if}
    {#if current.leases?.length}
      <h4>Recorded delivery attempts for this offset</h4>
      {#each current.leases as lease}
        <div class="row"><span>{lease.group} · Generation {lease.generation} · {lease.state}</span><small>{date(lease.at_ms)}</small></div>
      {/each}
    {/if}
  {/if}
</div>
