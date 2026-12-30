import { TRANSACTION } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  title: "概要",
  question: "トランザクションは、いつ始まって ID を得て、何をした時点でコミットしたことになり、何を手放して終わるか",
  order: 5,
  module: TRANSACTION,
};
