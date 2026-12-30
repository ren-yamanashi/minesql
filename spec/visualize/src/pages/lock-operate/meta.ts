import { LOCK } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  title: "シミュレーション",
  question: "どのロックがどの範囲を守って何を待たせるか。解放の後に誰が先に付与され、デッドロックでは誰が戻されるか",
  order: 8,
  module: LOCK,
};
