<script module>
  import { tv } from "tailwind-variants/lite";

  export const alertVariants = tv({
    base: "group/alert relative mb-[18px] w-full rounded-lg border border-solid px-4 py-3 wrap-anywhere",
    variants: {
      variant: {
        success: "bg-success text-success-foreground border-success-foreground/30",
        default: "bg-card text-card-foreground border-border",
        destructive: "bg-danger-soft text-destructive border-destructive/30",
      },
    },
    defaultVariants: {
      variant: "default",
    },
  });
</script>

<script>
  import { cx as cn } from "tailwind-variants/lite";

  let {
    ref = $bindable(null),
    class: className,
    variant = "default",
    children,
    ...restProps
  } = $props();
</script>

<div
  bind:this={ref}
  data-slot="alert"
  role="alert"
  class={cn(alertVariants({ variant }), className)}
  {...restProps}
>
  {@render children?.()}
</div>
