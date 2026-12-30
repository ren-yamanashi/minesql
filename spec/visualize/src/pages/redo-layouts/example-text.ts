import { type Example, toList } from "../rules/model";

/** An example of the model in one line. The steps that calculate a value are left out, since the result has the value. */
export function exampleText({ title, given, steps = [], result }: Example): string {
  const sentences = steps.filter((step) => typeof step === "string");
  return `${title}: ${given} → ${[...sentences, ...toList(result)].join("、")}`;
}
