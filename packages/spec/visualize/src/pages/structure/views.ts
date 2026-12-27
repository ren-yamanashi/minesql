import type { Detail } from "./box-size";

export type ViewName = "inside" | "node";

export type ViewDefinition = {
  name: ViewName;
  /** The element the view is about. */
  scope: string;
  /**
   * parts: the direct children of the scope and the relations between them.
   * contents: everything in the scope, with its attributes as boxes.
   */
  shows: "parts" | "contents";
  /** What the boxes hold, and which way the lines run, until the reader chooses. */
  detail: Detail;
  direction: "LR" | "TB";
  tab: string;
  title: string;
  question: string;
};

export const views: readonly ViewDefinition[] = [
  {
    name: "inside",
    scope: "btree",
    shows: "parts",
    detail: "summary",
    direction: "TB",
    tab: "1. 中",
    title: "構成要素の関係の図: B+Tree の中",
    question: "ツリーの形 (インデックス、ノード、レコード) と操作の位置 (カーソル) が、どう持ち合い、指し合うか",
  },
  {
    name: "node",
    scope: "btree.node",
    shows: "contents",
    detail: "full",
    direction: "LR",
    tab: "2. ノードの中",
    title: "中身の図: 1 つのノード (1 ページ) の中",
    question: "1 ページの中に何があり、それぞれ何を管理するか",
  },
];
