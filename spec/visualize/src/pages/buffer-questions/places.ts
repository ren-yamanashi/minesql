import { BUFFER, inModule } from "../../model/model";
import { href } from "../../route/route";
import { ruleOf } from "../buffer-operate/model-text";
import type { Places } from "../questions/cases";
import { questionOf } from "./scenes";

/** The name of this page in the address. */
export const PAGE = "buffer-questions";

/** A rule of the buffer pool is shown by the page of the model, the only page that has the rules of this module. */
export const places: Places = {
  rules: { ruleOf, hrefOf: (id) => href("model", { item: inModule(BUFFER, `rules.${id}`) }) },
  questionOf,
  questions: PAGE,
  simulation: "buffer-operate",
};
