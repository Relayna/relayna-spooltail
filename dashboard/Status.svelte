<script>
  import Badge from "./ui/Badge.svelte";
  let { item } = $props();
  let status = $derived(typeof item.event?.status === "string" && item.event.status ? item.event.status
    : /^.+\.feedback$/.test(item.topic) ? "Feedback" : /^.+\.cancel$/.test(item.topic) ? "Cancel request" : "Event");
</script>
<Badge class="task-status"
  variant={status === "completed" ? "success" : ["failed", "cancelled"].includes(status) ? "warning" : "default"}>
  {status}
</Badge>
