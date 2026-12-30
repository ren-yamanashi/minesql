import { TABLESPACE } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  title: "バイト配置",
  question: "空きを管理するページの欄が、どの順に、何バイトで並ぶか",
  order: 40,
  module: TABLESPACE,
};
