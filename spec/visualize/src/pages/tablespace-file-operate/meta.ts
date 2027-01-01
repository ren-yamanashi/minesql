import { TABLESPACE } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  group: "シミュレーション",
  title: "ファイルの作成、発見、伸長",
  question:
    "テーブルを作ると、どのファイルに何が書かれるか。起動するサーバーは、テーブルスペースのファイルをどう見つけるか",
  order: 9,
  module: TABLESPACE,
};
