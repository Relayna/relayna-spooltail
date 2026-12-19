<script>
  let { pairs } = $props();
</script>
{#each pairs as [label, value]}
  <div><dt>{label}</dt><dd>{value}</dd></div>
{/each}
