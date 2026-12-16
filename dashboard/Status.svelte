<script>
  import Badge from "./ui/Badge.svelte";
  let { event } = $props();
  let status = $derived(typeof event?.status === "string" && event.status ? event.status : "Event");
</script>
<Badge class="task-status"
  variant={status === "completed" ? "success" : ["failed", "cancelled"].includes(status) ? "warning" : "default"}>
  {status}
</Badge>
