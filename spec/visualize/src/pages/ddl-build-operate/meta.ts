import { DDL } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  group: "シミュレーション",
  title: "インデックスの構築",
  question:
    "インデックスの構築は、エントリーをどう並べ替え、一括ロードでどのページに入れるか。ページを埋める割合で何が変わるか",
  order: 10,
  module: DDL,
};
