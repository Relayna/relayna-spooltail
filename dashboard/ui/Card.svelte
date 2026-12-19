<script>
  import { cx as cn } from "tailwind-variants/lite";

  let {
    ref = $bindable(null),
    class: className,
    children,
    size = "default",
    ...restProps
  } = $props();
</script>

<section
  bind:this={ref}
  data-slot="card"
  data-size={size}
  class={cn("group/card min-w-0 overflow-hidden rounded-xl border border-solid border-border bg-card text-card-foreground shadow-xs data-[size=default]:px-6 data-[size=default]:py-[22px]", className)}
  {...restProps}
>
  {@render children?.()}
</section>
