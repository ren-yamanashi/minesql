import { DDL } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  group: "シミュレーション",
  title: "INPLACE",
  question:
    "インデックスを作る間や、テーブルを作り直す間に、ほかのトランザクションが行を変えると、変更はどこを通って新しいインデックスやテーブルに入るか。作ったインデックスは、いつから読み取りに使えるか",
  order: 9,
  module: DDL,
};
