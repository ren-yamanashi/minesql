import { inModule, models, RECOVERY } from "../../model/model";
import { href } from "../../route/route";
import type { Places } from "../questions/cases";
import type { RuleBody } from "../rules/model";
import { questionOf } from "./scenes";

// The type inferred from the JSON is that of another module's rules.
// The rules of the simulation are not used here, since they include those of other modules, which `hrefOf` cannot link
const rules = models[RECOVERY].rules as unknown as Record<string, RuleBody>;

export const places: Places = {
  rules: {
    ruleOf: (id) => (rules[id] === undefined ? undefined : { ...rules[id], id }),
    hrefOf: (id) => href("model", { item: inModule(RECOVERY, `rules.${id}`) }),
  },
  questionOf,
  questions: "recovery-questions",
  simulation: "recovery-operate",
};
