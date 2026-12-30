import { TRANSACTION } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  title: "シミュレーション",
  question:
    "トランザクションはどの操作で ID を得るか。コミットの途中のどのステップから、ほかのトランザクションに変更が見え、行ロックが空くか",
  order: 8,
  module: TRANSACTION,
};
