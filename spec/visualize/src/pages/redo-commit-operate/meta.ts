import { REDO } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  title: "シミュレーション (コミット)",
  question: "ページの変更とコミットの redo ログが、いつディスクに届くか。クラッシュすると、どこまで残るか",
  order: 8,
  module: REDO,
};
