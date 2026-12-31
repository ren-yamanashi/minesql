import { BOUNDARY } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  title: "概要",
  question:
    "サーバーのどの部分が、ストレージエンジンの何に、何を要求するか。ステートメントと起動で、要求はどの順に境界を越えるか",
  order: 0,
  module: BOUNDARY,
};
