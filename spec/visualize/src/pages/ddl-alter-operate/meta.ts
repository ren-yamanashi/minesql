import { DDL } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  title: "シミュレーション (ALTER TABLE)",
  question: "ALTER TABLE の方式は何で決まり、方式ごとに、テーブルの定義と行はどう変わるか",
  order: 10,
  module: DDL,
};
