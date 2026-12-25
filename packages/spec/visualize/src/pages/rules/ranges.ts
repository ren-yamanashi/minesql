import type { Bounds, Invariant } from "./model";

export type Range = { label: string; min: number; max: number; unit: string };

function rangeOf(label: string, bounds: Bounds | undefined): Range[] {
  if (typeof bounds?.min !== "number" || typeof bounds.max !== "number") return [];
  return [{ label, min: bounds.min, max: bounds.max, unit: bounds.unit ?? "" }];
}

/** The ranges of an invariant and its exceptions. Bounds with only one end say nothing a bar would add. */
export function rangesOf(rule: Invariant): Range[] {
  return [
    ...rangeOf("ふつう", rule.bounds),
    ...(rule.exceptions ?? []).flatMap((exception) => rangeOf(exception.when, exception.bounds)),
  ];
}
