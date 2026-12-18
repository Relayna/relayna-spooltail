<script>
  import { untrack } from "svelte";
  import Button from "./ui/Button.svelte";
  import Input from "./ui/Input.svelte";
  import NativeSelect from "./ui/NativeSelect.svelte";
  import { fields, filterValues, filterUrl } from "./filters.mjs";
  import { pages } from "./model.mjs";

  let { view, data, navigate } = $props();
  // The parent keys this form by route. Live updates must leave drafts alone.
  const page = untrack(() => view.page);
  const applied = untrack(() => filterValues(page, { ...view.filters, task_id: view.task }));
  const [query, primary, ...extra] = fields[page];
  const active = fields[page].filter(field => applied[field.key] != null);
  let draft = $state({ ...applied });
  let custom = $state("");
  let expanded = $state(false);
  let problem = $state("");
  let choices = $derived({
    topic: data?.topics ?? Object.keys(data?.partition_counts_by_topic ?? {}),
    group: data?.groups ?? [],
    partition: (data?.partitions ?? data?.partition_counts?.map(p => p.partition) ?? []).map(String),
  });

  function options(field) {
    const entries = field.options ? Object.entries(field.options) :
      (choices[field.key] ?? []).map(v => [v, field.key === "partition" ? "Partition " + v : v]);
    if (field.key === "partition" && page === "consumers") entries.unshift(["-1", "Global (All)"]);
    // Retain a bookmarked or vanished value even when no current row matches.
    const value = draft[field.key];
    if (value && !(field.key === "status" && value === "__custom") && !entries.some(([key]) => key === value)) entries.push([value, value]);
    return entries;
  }

  function apply(values) {
    const target = filterUrl(page, values);
    if (target === location.hash) navigate();
    else location.hash = target;
  }

  function submit(event) {
    event.preventDefault();
    const values = filterValues(page, draft);
    if (values.status === "__custom") values.status = custom;
    for (const [low, high] of [["min_depth", "max_depth"], ["min_offset", "max_offset"]]) {
      if (Number(values[low]) > Number(values[high])) {
        expanded = true;
        problem = low === "min_depth" ? "Minimum messages must not exceed maximum messages."
          : "From offset must not exceed through offset.";
        return;
      }
    }
    apply(values);
  }
</script>

{#snippet choice(field)}
  <NativeSelect id={"filter-" + field.key} name={field.key} aria-label={field.label} bind:value={draft[field.key]}>
    <option value="">{field.all}</option>
    {#if field.key === "status"}<option value="__custom">Custom status…</option>{/if}
    {#each options(field) as [value, label] (value)}
      <option {value}>{label}</option>
    {/each}
  </NativeSelect>
{/snippet}

{#if page === "tasks"}
  <div class="activity-links" role="group" aria-label="Task activity">
    {#each [["", "All events"], ["waiting", "Waiting for input"], ["feedback", "Feedback"], ["cancel", "Cancellation requests"]] as [key, label]}
      <a aria-current={(applied.activity ?? "") === key ? "page" : undefined}
        href={filterUrl("tasks", { task_id: view.task, activity: key })}>
        {label}
        {#if key === "waiting" && data?.waiting_input}
          <span title={view.task ? "Current task" : "Distinct task IDs across all queues"}>{data.waiting_input.tasks}</span>
        {/if}
      </a>
    {/each}
  </div>
{/if}

<form id="search" class="filters" aria-label={"Filter " + pages[page]} onsubmit={submit} oninput={() => problem = ""}>
  <div class="filter-bar">
    <div class="filter-query">
      <svg aria-hidden="true"><use href="#i-search"/></svg>
      <Input id={page === "tasks" ? "task-id" : "filter-q"} type="search" autocomplete="off" maxlength="256"
        name={query.key} aria-label={query.label} placeholder={page === "tasks" ? "Enter an exact task ID" : query.label}
        bind:value={draft[query.key]}/>
    </div>
    {@render choice(primary)}
    <Button variant={expanded ? "secondary" : "outline"} id="more-filters" aria-expanded={expanded} aria-controls="filter-fields"
      onclick={() => expanded = !expanded}>
      <svg aria-hidden="true"><use href="#i-filter"/></svg> Filters
    </Button>
    <Button type="submit" id="apply-filters">{page === "tasks" ? "Search" : "Apply"}</Button>
  </div>
  {#if page === "tasks" && draft.status === "__custom"}
    <Input type="text" aria-label="Custom event status" placeholder="Enter a custom event status" maxlength="256" required bind:value={custom}/>
  {/if}
  <div id="filter-fields" hidden={!expanded}>
    {#each extra as field (field.key)}
      <div>
        <label for={"filter-" + field.key}>{field.label}</label>
        {#if field.type}
          <Input id={"filter-" + field.key} name={field.key} type={field.type} bind:value={draft[field.key]}
            min={field.min} max={field.type === "number" ? Number.MAX_SAFE_INTEGER : undefined}
            placeholder={field.type === "number" ? "Any" : "Contains…"} autocomplete="off"/>
        {:else}
          {@render choice(field)}
        {/if}
      </div>
    {/each}
  </div>
  {#if problem}<p role="alert" class="filter-error">{problem}</p>{/if}
  {#if active.length}
    <div class="filter-tags" aria-label="Applied filters" role="group">
      {#each active as field}
        {@const value = applied[field.key]}
        {@const label = field.type ? value : options(field).find(([key]) => key === value)?.[1] ?? value}
        <Button variant="secondary" size="sm" aria-label={"Remove " + field.label + " filter"}
          onclick={() => apply({ ...applied, [field.key]: "" })}>
          <span>{field.key === "q" ? "Contains" : field.label} · <bdi>{label}</bdi></span>
          <svg aria-hidden="true"><use href="#i-x"/></svg>
        </Button>
      {/each}
      <Button variant="link" size="sm" id="clear" onclick={() => apply({})}>Clear all</Button>
    </div>
  {/if}
  {#if active.length && data}
    <small class="filter-results" role="status">
      {#if page === "queues"}{data.matching_queues} matching {data.matching_queues === 1 ? "queue" : "queues"} · Storage covers the whole broker.
      {:else}{data.items.length} {data.items.length === 1 ? "match" : "matches"} on this page{data.next != null ? " · More results available" : ""}{page === "consumers" ? " · Only the topic changes partition counts." : ""}{/if}
    </small>
  {/if}
</form>
