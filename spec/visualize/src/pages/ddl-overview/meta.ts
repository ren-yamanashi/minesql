import { DDL } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  title: "概要",
  question: "テーブルを変える間も行を変えられ、途中で失敗しても元に戻るのは、変更と操作をどこに記録しているからか",
  order: 5,
  module: DDL,
};
