<script>
  import Alert from "./ui/Alert.svelte";
  import Button from "./ui/Button.svelte";
  import ButtonGroup from "./ui/ButtonGroup.svelte";
  import NativeSelect from "./ui/NativeSelect.svelte";
  import { onMount } from "svelte";
  import { pages, route, pageUrl, latestRequest, request, clock } from "./model.mjs";
  import Filters from "./Filters.svelte";
  import QueuePanels from "./QueuePanels.svelte";
  import Overview from "./Overview.svelte";
  import Listings from "./Listings.svelte";
  import Inspector from "./Inspector.svelte";

  const icons = { overview: "layout-dashboard", queues: "list-tree", tasks: "search",
    "dead-letters": "inbox", consumers: "network" };
  const fetchPage = latestRequest(request);
  let view = $state(route(location.hash));
  let cursors = $state([null]);
  let data = $state.raw(null);
  let updated = $state("");
  let loading = $state(false);
  let paused = $state(false);
  let queueInterval = $state(5);
  let monitoring = $derived(view.page === "overview" || view.page === "queues");
  let interval = $derived(monitoring ? queueInterval : 5);
  let error = $state("");
  let notice = $state("");
  let inspection = $state.raw(null);
  let topic = $state("");
  let latency = $state(false);
  let main;
  let timer;
  let pollTitle = $derived(paused ? "Resume automatic refresh" : "Pause automatic refresh");

  function schedule() {
    clearTimeout(timer);
    if (!paused && !document.hidden && !inspection && !loading) timer = setTimeout(load, interval * 1000);
  }

  async function load() {
    clearTimeout(timer);
    loading = true;
    try {
      const next = await fetchPage(pageUrl(view, cursors.at(-1)), view.filters?.status ? 90_000 : 15_000);
      if (!next) return;
      if (view.page !== "overview" && !Array.isArray(next.items)) throw new Error("Missing rows.");
      if (view.page === "overview" && (!next.stats || !Array.isArray(next.samples) ||
          !Array.isArray(next.partitions))) throw new Error("Missing broker metrics.");
      data = next;
      updated = clock(Date.now());
      error = "";
    } catch (err) {
      error = err.message + (data ? " Showing the last successful update." : " Use Refresh to retry.");
    }
    loading = false;
    schedule();
  }

  function changePage(stack) {
    cursors = stack;
    data = null;
    error = notice = updated = "";
    window.scrollTo(0, 0);
    load();
  }

  function navigate() {
    inspection = null;
    view = route(location.hash);
    changePage([null]);
  }

  function inspect(title, item) {
    inspection = { title, item };
    clearTimeout(timer);
  }

  function close(message) {
    inspection = null;
    if (message) {
      notice = message;
      load();
    } else schedule();
  }

  onMount(() => {
    load();
    return () => clearTimeout(timer);
  });
</script>

<svelte:head><title>{pages[view.page]} · Spooltail</title></svelte:head>
<svelte:window onhashchange={navigate} />
<svelte:document onvisibilitychange={() => {
  if (!document.hidden && !paused && !inspection) load();
  else schedule();
}} />

<a class="skip" href="#main" onclick={event => { event.preventDefault(); main.focus(); }}>Skip to content</a>
<aside class="flex flex-col bg-sidebar text-sidebar-foreground">
  <a class="brand" href="#overview"><svg aria-hidden="true"><use href="#i-layers"/></svg> Spooltail</a>
  <nav aria-label="Broker">
    {#each Object.entries(pages) as [id, label]}
      <a class="rounded-lg font-medium motion-safe:transition-colors hover:bg-sidebar-accent aria-[current=page]:bg-primary aria-[current=page]:text-primary-foreground" href={"#" + id} aria-current={view.page === id ? "page" : undefined}>
        <svg aria-hidden="true"><use href={"#i-" + icons[id]}/></svg>
        {#if id === "tasks"}<span class="wide">Task explorer</span><span class="compact">Tasks</span>{:else}{label}{/if}
      </a>
    {/each}
  </nav>
  <div class="host"><svg aria-hidden="true"><use href="#i-server"/></svg> <span id="host">{location.host}</span></div>
</aside>

<main id="main" tabindex="-1" bind:this={main}>
  <header>
    <h1 id="title">{pages[view.page]}</h1>
    <div class="flex items-center gap-2 max-[480px]:gap-1.5">
      <span id="updated">{updated ? "Updated " + updated : ""}</span>
      <ButtonGroup aria-label="Automatic refresh">
        <Button variant="outline" id="poll" title={pollTitle} aria-label={pollTitle}
          class={paused ? "paused" : error ? "stale" : ""}
          onclick={() => { paused = !paused; if (paused) schedule(); else load(); }}>
          <span class="dot"></span><span id="poll-label">{paused ? "Paused" : (error ? "Retry" : "Live") + (monitoring ? "" : " · 5s")}</span>
          <svg aria-hidden="true"><use href={paused ? "#i-play" : "#i-pause"}/></svg>
        </Button>
        {#if monitoring}
          <NativeSelect size="sm" id="interval" aria-label="Queue refresh interval" title="Queue refresh interval"
            value={queueInterval} onchange={event => { queueInterval = Number(event.currentTarget.value); schedule(); }}>
            {#each [1, 5, 15] as seconds}<option value={seconds}>{seconds}s</option>{/each}
          </NativeSelect>
        {/if}
      </ButtonGroup>
      <Button size="icon" variant="outline" id="refresh" title="Refresh now" aria-label="Refresh now" disabled={loading}
        onclick={() => { notice = ""; load(); }}><svg aria-hidden="true"><use href="#i-refresh-cw"/></svg></Button>
    </div>
  </header>
  <Alert id="notice" role="status" variant="success" hidden={!notice}>{notice}</Alert>
  <Alert id="error" variant="destructive" hidden={!error}>{error}</Alert>
  {#if view.page !== "overview"}
    {#key view}<Filters {view} {data} {navigate} />{/key}
  {/if}
  {#if data && monitoring}
    <QueuePanels {data} filtered={!!view.filters} compact={view.page === "overview"} />
  {/if}
  {#if view.page === "overview"}
    {#if data}<Overview {data} {inspect} bind:latency />{/if}
  {:else}
    <Listings {view} {data} {inspect} bind:topic page={cursors.length}
      previous={() => changePage(cursors.slice(0, -1))} next={() => changePage([...cursors, data.next])} />
  {/if}
  {#if loading && !data}<p id="loading" role="status">{view.filters?.status ? "Searching retained events by status…" : "Connecting to broker…"}</p>{/if}
</main>
{#if inspection}
  {#key inspection}<Inspector {...inspection} {close} />{/key}
{/if}
