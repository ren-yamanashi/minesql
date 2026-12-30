import { UNDO } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  title: "概要",
  question: "行を 1 つ変えると、変更前の値はどこに残るか。だれがそれを使い、いつ後始末するか",
  order: 5,
  module: UNDO,
};
