import { hrefWith, useRoute } from "../route/route";
import "./variant.css";

export type Variant<Name extends string> = { name: Name; label: string };

/** The variant the route names with the given param, or the first one. */
export function useVariant<Name extends string>(variants: readonly Variant<Name>[], param = "variant"): Name {
  const route = useRoute();
  const named = route.params.get(param);
  const found = variants.find((variant) => variant.name === named);
  return (found ?? variants[0]).name;
}

type Props<Name extends string> = { title: string; variants: readonly Variant<Name>[]; param?: string };

/** Links that switch between ways of showing the same content, for comparing them on the screen. */
export function VariantSwitch<Name extends string>({ title, variants, param = "variant" }: Props<Name>) {
  const route = useRoute();
  const current = useVariant(variants, param);
  return (
    <nav className="variant-switch" aria-label={title}>
      <span className="variant-switch-title">{title}</span>
      {variants.map((variant) => (
        <a
          key={variant.name}
          href={hrefWith(route, { [param]: variant.name })}
          aria-current={variant.name === current ? "true" : undefined}
        >
          {variant.label}
        </a>
      ))}
    </nav>
  );
}
