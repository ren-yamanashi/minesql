import { DDL } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  group: "シミュレーション",
  title: "DDL ログ",
  question: "テーブルを作る、消す、名前を変える DDL が途中で終わると、DDL ログに何が残り、再生は何を片付けるか",
  order: 11,
  module: DDL,
};
