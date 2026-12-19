<script>
  import Button from "./ui/Button.svelte";
  import Input from "./ui/Input.svelte";
  import { onMount } from "svelte";
  import { request, queueUrl, num, age } from "./model.mjs";
  import Facts from "./Facts.svelte";

  let { item } = $props();
  let topic = $state("");
  let group = $state("");
  let loading = $state(false);
  let result = $state.raw(null);
  let error = $state("");

  onMount(() => {
    if (item) {
      topic = item.topic;
      group = item.group;
      load();
    }
  });

  async function load() {
    loading = true;
    error = "";
    try {
      result = await request(queueUrl(topic, group) + "/stats");
    } catch (err) {
      error = err.message;
    } finally {
      loading = false;
    }
  }
</script>

<form class="lookup" onsubmit={event => { event.preventDefault(); load(); }}>
  <label for="lookup-topic">Topic<Input id="lookup-topic" required maxlength="256" autocomplete="off" disabled={loading} bind:value={topic}/></label>
  <label for="lookup-group">Work group<Input id="lookup-group" required maxlength="256" autocomplete="off" disabled={loading} bind:value={group}/></label>
  <Button type="submit" disabled={loading}>Load statistics</Button>
</form>
<div role="status">
  {#if loading}Loading statistics…
  {:else if error}{error}
  {:else if result}
    <dl><Facts pairs={[
      ["Messages in queue", num(result.queue_depth)], ["Ready", num(result.ready)],
      ["Oldest ready", age(result.oldest_ready_age_ms)], ["Leased", num(result.leased)],
      ["Delayed", num(result.delayed)], ["Waiting for input (included in delayed)", num(result.waiting_input)], ["Dead letters", num(result.dead_lettered)],
      ["Expired leases", num(result.expired_leases)],
      ["Expired lease redeliveries", num(result.expired_lease_redeliveries_total)],
      ["Retries in the last minute", num(result.retries_per_minute)],
      ["Retries since startup", num(result.retries_total)],
    ]}/></dl>
  {/if}
</div>
