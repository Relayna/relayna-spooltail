<script>
  import Button from "./ui/Button.svelte";
  import { onMount } from "svelte";
  import { clock, num, ms } from "./model.mjs";
  import Table from "./Table.svelte";
  import QueueLookup from "./QueueLookup.svelte";
  import Execution from "./Execution.svelte";
  import DeadLetter from "./DeadLetter.svelte";

  let { title, item, close } = $props();
  let dialog;
  let opener;
  let busy = $state(false);
  onMount(() => {
    opener = document.activeElement;
    dialog.showModal();
  });

  function dismiss(message) {
    if (busy && !message) return;
    // Close while the dialog is still connected so focus can return to its trigger.
    dialog.close();
    opener?.focus({ preventScroll: true });
    close(message);
  }
</script>

<dialog bind:this={dialog} aria-labelledby="dialog-title"
  oncancel={event => { event.preventDefault(); dismiss(); }}>
  <div class="row">
    <h2 id="dialog-title">{title}</h2>
    <Button size="icon" variant="outline" id="close" aria-label="Close dialog" disabled={busy} onclick={() => dismiss()}>
      <svg aria-hidden="true"><use href="#i-x"/></svg>
    </Button>
  </div>
  <div id="detail">
    {#if title === "Traffic by second"}
      <Table items={[...item].reverse()} headers={["Time", "Publishes", "Mean publish", "Claims", "Mean claim"]}>
        {#snippet children(s, i)}
          {[clock(s.at_ms), num(s.publishes), ms(s.publish_ms), num(s.claims), ms(s.claim_ms)][i]}
        {/snippet}
      </Table>
    {:else if title === "Execution debugger"}
      <Execution task={item}/>
    {:else if title === "Event payload"}
      <!-- svelte-ignore a11y_no_noninteractive_tabindex (Keyboard users need to scroll long payloads.) -->
      <pre tabindex="0" aria-label="Event payload">{JSON.stringify(item, null, 2)}</pre>
    {:else if title === "Inspect queue"}
      <QueueLookup {item}/>
    {:else if title === "Dead letter"}
      <DeadLetter {item} close={dismiss} bind:busy/>
    {/if}
  </div>
</dialog>
