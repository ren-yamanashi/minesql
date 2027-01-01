import { BOUNDARY } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  group: "シミュレーション",
  title: "INSERT・UPDATE・DELETE",
  question:
    "行の挿入・更新・削除で、サーバーはストレージエンジンに何を要求し、AUTO_INCREMENT の値とトランザクションはどう進むか",
  order: 2,
  module: BOUNDARY,
};
