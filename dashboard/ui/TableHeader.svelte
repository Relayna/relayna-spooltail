<script>
  import { cx as cn } from "tailwind-variants/lite";

  let {
    ref = $bindable(null),
    class: className,
    children,
    ...restProps
  } = $props();
</script>

<thead
  bind:this={ref}
  data-slot="table-header"
  class={cn("border-b border-solid border-border bg-secondary", className)}
  {...restProps}
>
  {@render children?.()}
</thead>
