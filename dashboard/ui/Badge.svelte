<script module>
  import { tv } from "tailwind-variants/lite";

  export const badgeVariants = tv({
    base: "group/badge inline-flex w-fit shrink-0 items-center justify-center rounded-full px-2.5 py-1 text-[12px] font-semibold leading-4",
    variants: {
      variant: {
        default: "bg-secondary text-secondary-foreground",
        success: "bg-success text-success-foreground",
        warning: "bg-warning text-warning-foreground",
        destructive: "bg-destructive text-white",
        outline: "border border-solid border-border text-foreground",
        ghost: "text-muted-foreground",
        link: "text-primary underline",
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
    href,
    class: className,
    variant = "default",
    children,
    ...restProps
  } = $props();
</script>

<svelte:element
  this={href ? "a" : "span"}
  bind:this={ref}
  data-slot="badge"
  data-variant={variant}
  {href}
  class={cn(badgeVariants({ variant }), className)}
  {...restProps}
>
  {@render children?.()}
</svelte:element>
