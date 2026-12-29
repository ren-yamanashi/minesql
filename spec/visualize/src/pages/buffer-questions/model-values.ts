import { ruleOf } from "../buffer-operate/model-text";
import type { Invariant, Lookup, Rule } from "../rules/model";

function shaped<Shape extends Rule["shape"]>(id: string, shape: Shape): Extract<Rule, { shape: Shape }> {
  const rule = ruleOf(id);
  if (rule?.shape !== shape) throw new Error(`no ${shape}: ${id}`);
  return rule as Extract<Rule, { shape: Shape }>;
}

export const invariantOf = (id: string): Invariant => shaped(id, "invariant");
export const lookupOf = (id: string): Lookup => shaped(id, "lookup");

/** What the rule lists in order, like the mutexes in the order they are taken. */
export function sequenceOf(id: string): string[] {
  const { sequence } = invariantOf(id);
  if (sequence === undefined) throw new Error(`no sequence: ${id}`);
  return sequence;
}

/** A number of the rule with its unit, by what the model says the number is of. */
export function quantityOf(id: string, subject: string): { value: number | string; unit: string } {
  const quantity = ruleOf(id)?.quantities?.find((one) => one.subject === subject);
  if (quantity === undefined) throw new Error(`no quantity: ${id} ${subject}`);
  return { value: quantity.value, unit: quantity.unit ?? "" };
}

/** Why the rule holds, as the model gives its first reason. */
export function reasonOf(id: string): string {
  const reason = ruleOf(id)?.reasons?.[0];
  if (reason === undefined) throw new Error(`no reason: ${id}`);
  return reason.text;
}
