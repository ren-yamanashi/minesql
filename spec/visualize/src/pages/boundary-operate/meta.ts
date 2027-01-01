import { BOUNDARY } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  group: "シミュレーション",
  title: "SELECT",
  question:
    "範囲の SELECT で、サーバーはストレージエンジンに何を要求し、何が返り、ストレージエンジンの中で何が起きるか",
  order: 1,
  module: BOUNDARY,
};
