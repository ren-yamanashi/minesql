import { ruleById } from "../../rules/model";

export type Sizes = { space: number; half: number; max: number };

/** The free space of an empty node, its half and the limit of a record, as the example of the model has them. */
export function sizesOf(): Sizes {
  const rule = ruleById.get("empty-free-space");
  const steps = rule?.shape === "formula" ? (rule.examples?.[0]?.steps ?? []) : [];
  const [space, half, max] = steps.map((step) => (typeof step === "string" ? undefined : step.equals));
  if (typeof space !== "number" || typeof half !== "number" || typeof max !== "number")
    throw new Error("no sizes in the example of the rule empty-free-space");
  return { space, half, max };
}
