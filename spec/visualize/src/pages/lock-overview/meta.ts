import { LOCK } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  title: "概要",
  question: "2 つのトランザクションが同じレコードをロックしようとすると、後の要求はどこで待ち、だれが付与するか",
  order: 5,
  module: LOCK,
};
