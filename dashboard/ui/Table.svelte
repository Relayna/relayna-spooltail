<script>
  import { cx as cn } from "tailwind-variants/lite";

  let {
    ref = $bindable(null),
    class: className,
    containerClass,
    children,
    ...restProps
  } = $props();
</script>

<div data-slot="table-container" class={cn("relative w-full overflow-x-auto", containerClass)}>
  <table bind:this={ref} data-slot="table" class={cn("w-full border-collapse text-left", className)} {...restProps}>
    {@render children?.()}
  </table>
</div>
