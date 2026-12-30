import { inModule, TABLESPACE } from "../../model/model";
import { href } from "../../route/route";
import type { Places } from "../questions/cases";
import { ruleOf } from "../tablespace-operate/model-text";
import { questionOf } from "./scenes";

/** A rule is shown by the page of the model, the only page that has the rules of this module. */
export const places: Places = {
  rules: { ruleOf, hrefOf: (id) => href("model", { item: inModule(TABLESPACE, `rules.${id}`) }) },
  questionOf,
  questions: "tablespace-questions",
  simulation: "tablespace-operate",
};
