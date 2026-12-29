import { REDO } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  title: "概要",
  question: "ページへの変更の記録が、どこを通ってディスクに届くか。コミットはどこで待つか",
  order: 5,
  module: REDO,
};
