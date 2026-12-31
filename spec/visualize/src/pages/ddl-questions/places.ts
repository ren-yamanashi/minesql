import { DDL, inModule, models } from "../../model/model";
import { href } from "../../route/route";
import type { Places } from "../questions/cases";
import type { RuleBody } from "../rules/model";
import { questionOf } from "./scenes";

// The type inferred from the JSON is that of another module's rules.
const rules = models[DDL].rules as unknown as Record<string, RuleBody>;

/** Where the questions of the DDL find their rules and the pages they link to. */
export const places: Places = {
  rules: {
    ruleOf: (id) => (rules[id] === undefined ? undefined : { ...rules[id], id }),
    hrefOf: (id) => href("model", { item: inModule(DDL, `rules.${id}`) }),
  },
  questionOf,
  questions: "ddl-questions",
  simulation: "ddl-inplace-operate",
};

/** The places for the answer to the question, whose examples may be in the simulation of the build of an index. */
export const placesOf = (question: string | null): Places =>
  question === "fill-page" ? { ...places, simulation: "ddl-build-operate" } : places;
