import { RECOVERY } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  title: "シミュレーション",
  question: "サーバーが止まると何が残り、起動はそれだけを使って、どの順に元の状態へ直すか",
  order: 8,
  module: RECOVERY,
};
