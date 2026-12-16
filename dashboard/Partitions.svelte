<script>
  import Card from "./ui/Card.svelte";
  import NativeSelect from "./ui/NativeSelect.svelte";
  import { num } from "./model.mjs";
  import Distribution from "./Distribution.svelte";
  let { data, topic = $bindable(), fixed = false } = $props();
  let topics = $derived(data.partition_counts_by_topic ?? {});
  let names = $derived(Object.keys(topics));
  let selected = $derived(fixed || Object.hasOwn(topics, topic) ? topic : "");
  $effect(() => { if (topic && !selected) topic = ""; });

  // Missing pairs in a valid sparse map have no retained messages.
  let rows = $derived.by(() => {
    const counts = data.partition_counts;
    const pairs = topics[selected];
    if (!Array.isArray(counts) || (selected && !pairs)) return [];
    const result = [];
    for (const p of counts) {
      if (!Number.isSafeInteger(p?.partition) || p.partition < 0) return [];
      const value = !selected ? p.retained : Object.hasOwn(pairs, p.partition) ? pairs[p.partition] : 0;
      if (!Number.isSafeInteger(value) || value < 0) return [];
      result.push({ name: "Partition " + p.partition, value });
    }
    return result;
  });
  let sum = $derived(rows.reduce((n, p) => n + p.value, 0));
  let total = $derived(rows.length && Number.isSafeInteger(sum) ? sum : null);
</script>

<Card class="distribution" id="partition-chart" aria-labelledby="partition-title">
  <div class="row chart-heading">
    <h2 id="partition-title">Partition distribution</h2>
    {#if fixed}
      <small>Filtered topic · <bdi>{topic}</bdi></small>
    {:else}
    <div class="topic-filter">
      <label for="partition-topic">Chart topic</label>
      <NativeSelect class="w-64 max-[700px]:flex-1" id="partition-topic" aria-controls="partition-bars" aria-describedby="partition-total"
        bind:value={topic} disabled={!names.length}>
        <option value="">All topics</option>
        {#each names as name (name)}<option value={name}>{name}</option>{/each}
      </NativeSelect>
    </div>
    {/if}
  </div>
  <small id="partition-total">{#if total != null}Share of {num(total)} retained {total === 1 ? "message" : "messages"} {#if selected}in “<bdi>{selected}</bdi>”{:else}across all topics{/if}{/if}</small>
  <small id="partition-scale">{total == null ? "Retained message counts unavailable."
    : total === 0 ? "No retained messages in any partition"
    : "100% means one partition holds all retained messages" + (selected ? " for this topic" : "") + ", including those already read."}</small>
  <Distribution id="partition" title="partition-title" description="partition-total partition-scale" {rows} {total}/>
  <div class="placement-note">
    <svg aria-hidden="true"><use href="#i-layers"/></svg>
    <p><strong>One partition per message.</strong> A task move sends only future messages to the new partition.
      Spooltail identifies messages by topic, task ID and event ID. It doesn’t track identical payloads across IDs.</p>
  </div>
</Card>
