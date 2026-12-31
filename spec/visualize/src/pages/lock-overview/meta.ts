import { LOCK } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  title: "概要",
  question: "どのステートメントがどの行ロックを取り、後から要求した行ロックはどの組み合わせで待つか",
  order: 5,
  module: LOCK,
};
