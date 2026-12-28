import { BTREE } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  title: "シミュレーション",
  question: "検索・挿入・更新・削除・走査をすると、B+Tree の中で何がどの順に起き、ツリーはどう変わるか",
  order: 8,
  module: BTREE,
};
