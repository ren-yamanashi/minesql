import { UNDO } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  title: "シミュレーション",
  question: "行を変えると undo ログに何が残るか。ロールバックとコミットは、それをどう使い、どう後始末するか",
  order: 8,
  module: UNDO,
};
