import { MVCC } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  title: "シミュレーション",
  question:
    "同じ行を読んでも、トランザクションごとに見えるバージョンが違うのはなぜか。パージは、古いバージョンをいつ消せるか",
  order: 8,
  module: MVCC,
};
