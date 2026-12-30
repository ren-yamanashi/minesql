import { inModule, models, TRANSACTION } from "../../model/model";
import { href } from "../../route/route";
import type { Places } from "../questions/cases";
import type { RuleBody } from "../rules/model";
import { questionOf } from "./scenes";

// The type inferred from the JSON is that of another module's rules.
// The rules of the simulation are not used here, since they include those of other modules, which `hrefOf` cannot link
const rules = models[TRANSACTION].rules as unknown as Record<string, RuleBody>;

export const places: Places = {
  rules: {
    ruleOf: (id) => (rules[id] === undefined ? undefined : { ...rules[id], id }),
    hrefOf: (id) => href("model", { item: inModule(TRANSACTION, `rules.${id}`) }),
  },
  questionOf,
  questions: "transaction-questions",
  simulation: "transaction-operate",
};
