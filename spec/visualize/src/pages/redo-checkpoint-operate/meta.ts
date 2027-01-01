import { REDO } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  group: "シミュレーション",
  title: "チェックポイント",
  question: "チェックポイントの LSN がいつ進むか。redo ログファイルの空きが足りなくなると、何が起きるか",
  order: 9,
  module: REDO,
};
