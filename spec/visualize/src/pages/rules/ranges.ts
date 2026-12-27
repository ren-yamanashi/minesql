import type { Bounds, Invariant } from "./model";

export type Range = { label: string; min: number; max: number; unit: string };

/** One end of bounds that state only that end. `label` is undefined for the bounds of the rule itself. */
export type Limit = { label?: string; side: "min" | "max"; value: number | string; unit: string };

function rangeOf(label: string, bounds: Bounds | undefined): Range[] {
  if (typeof bounds?.min !== "number" || typeof bounds.max !== "number") return [];
  return [{ label, min: bounds.min, max: bounds.max, unit: bounds.unit ?? "" }];
}

function limitOf(label: string | undefined, bounds: Bounds | undefined): Limit[] {
  if (bounds === undefined || (bounds.min === undefined) === (bounds.max === undefined)) return [];
  const side = bounds.min === undefined ? "max" : "min";
  return [{ label, side, value: bounds[side] as number | string, unit: bounds.unit ?? "" }];
}

/** The ranges of an invariant and its exceptions. Bounds with only one end say nothing a bar would add. */
export function rangesOf(rule: Invariant): Range[] {
  return [
    ...rangeOf("ふつう", rule.bounds),
    ...(rule.exceptions ?? []).flatMap((exception) => rangeOf(exception.when, exception.bounds)),
  ];
}

/** The bounds of an invariant and its exceptions that state one end only. */
export function limitsOf(rule: Invariant): Limit[] {
  return [
    ...limitOf(undefined, rule.bounds),
    ...(rule.exceptions ?? []).flatMap((exception) => limitOf(exception.when, exception.bounds)),
  ];
}
