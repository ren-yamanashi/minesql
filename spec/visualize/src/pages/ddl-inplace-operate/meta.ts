import { DDL } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  title: "シミュレーション (INPLACE)",
  question:
    "インデックスを作る間に、ほかのトランザクションが行を変えると、変更はどこを通って新しいインデックスに入るか",
  order: 9,
  module: DDL,
};
