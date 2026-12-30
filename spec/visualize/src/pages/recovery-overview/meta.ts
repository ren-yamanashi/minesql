import { RECOVERY } from "../../model/model";
import type { PageMeta } from "../../shell/pages";

export const meta: PageMeta = {
  title: "概要",
  question: "起動のときに、ディスクの何を読んで、何をどの順に直すか。正常終了は、次の起動に何を残すか",
  order: 5,
  module: RECOVERY,
};
