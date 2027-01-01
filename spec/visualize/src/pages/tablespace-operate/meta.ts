import { TABLESPACE } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  group: "シミュレーション",
  title: "ページの割り当てと解放",
  question: "テーブルが大きくなると、ファイルのどのページが使われるか。消した分のページは、どこへ戻るか",
  order: 8,
  module: TABLESPACE,
};
