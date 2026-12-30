import { MVCC } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  title: "概要",
  question: "行の古いバージョンは、だれが読み、いつ消えるか",
  order: 5,
  module: MVCC,
};
