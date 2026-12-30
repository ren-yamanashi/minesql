import { REDO } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  title: "バイト配置",
  question: "redo ログファイルから redo ログレコードの中身まで、欄がどの順に、何バイトで並ぶか",
  order: 40,
  module: REDO,
};
