<script>
  import Button from "./ui/Button.svelte";
  import { onMount, tick } from "svelte";
  import { request, taskUrl, redriveRequest, deadLetterUrl } from "./model.mjs";
  import Facts from "./Facts.svelte";

  let { item, close, busy = $bindable() } = $props();
  let detail = $state.raw(null);
  let args;
  let error = $state("");
  let confirming = $state(false);
  let note = $state("");
  let start = $state(null), cancel = $state(null);

  async function inspect() {
    try {
      const response = await request(deadLetterUrl(item));
      args = redriveRequest(item, response);
      detail = response;
    } catch (err) {
      error = err.message;
    }
  }
  onMount(() => { inspect(); });

  async function toggle(value) {
    confirming = value;
    note = value ? "Requeue " + item.task_id + " in " + item.topic + " for " + item.group +
      "? A worker can take this task immediately." : "";
    await tick();
    (value ? cancel : start)?.focus();
  }

  async function confirm() {
    if (busy) return;
    busy = true;
    note = "Requeuing…";
    try {
      const receipt = await request(...args);
      if (receipt.ok !== true) throw new Error("Missing redrive receipt.");
      close("Redrive accepted for " + item.task_id + " in " + item.group + ".");
    } catch (err) {
      note = err.message + " Verify the queue or retry the same generation.";
    } finally {
      busy = false;
    }
  }
</script>

<div class="failure-callout">
  <svg class="failure-icon" aria-hidden="true"><use href="#i-alert"/></svg>
  <div><h3>Failure reason</h3><p>{item.reason || "No reason supplied"}</p></div>
</div>
<dl class="dead-facts">
  <div><dt>Task</dt><dd><a href={taskUrl(item.task_id)}>{item.task_id}</a></dd></div>
  <Facts pairs={[["Topic", item.topic], ["Work group", item.group], ["Partition", item.partition ?? 0],
    ["Offset", item.offset], ["Generation", item.generation]]}/>
</dl>
<div class="dead-content">
  {#if error}
    <p role="status" class="inspection-error">{error}</p>
  {:else if !detail}
    <p role="status">Loading original event…</p>
  {:else}
    <div class="row event-heading"><h3>Original event</h3><small>Event ID {item.event_id}</small></div>
    <!-- svelte-ignore a11y_no_noninteractive_tabindex (Keyboard users need to scroll long payloads.) -->
    <pre tabindex="0" aria-label="Event payload">{JSON.stringify(detail.record.event, null, 2)}</pre>
    <p role="status" class="redrive-note">{note}</p>
    <div class="actions">
      {#if confirming}
        <Button variant="outline" bind:ref={cancel} disabled={busy} onclick={() => toggle(false)}>Cancel</Button>
        <Button disabled={busy} onclick={confirm}>Confirm redrive</Button>
      {:else}
        <Button bind:ref={start} onclick={() => toggle(true)}>Redrive…</Button>
      {/if}
    </div>
  {/if}
</div>
