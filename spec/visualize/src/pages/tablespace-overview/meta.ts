import { TABLESPACE } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  title: "概要",
  question: "テーブルの行は、どのファイルのどのページに入るか。ファイルの中の空きを、どの単位で管理するか",
  order: 5,
  module: TABLESPACE,
};
