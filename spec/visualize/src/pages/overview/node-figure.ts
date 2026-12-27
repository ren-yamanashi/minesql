import { bandOf } from "../layouts/band";
import { layoutModel } from "../layouts/layout-model";
import { chainOf, type NodePage } from "../operate/node/node-page";
import type { Box } from "../../map/view";
import type { PartName } from "./parts";
import type { Step } from "./place";
import { isEnd, stepOf } from "./record-names";

/** A box of a picture that shows what is inside it when the reader comes closer. */
export type Opening = { step: Step; box: Box };

const TOP = 104;
export const BOX = { width: 94, height: 64 };
/** Where the slots and the list start, right of their names. */
const ROW = 170;
const STEP = 118;
export const LIST_TOP = 262;
export const SLOT_TOP = 464;
/** The room around the boxes of a row. */
export const PAD = { side: 12, top: 20, bottom: 40 };

/** Wide enough for the name, since the lengths in bytes differ too much to draw them to scale. */
const widths: Record<string, number> = {
  ファイルヘッダー: 130,
  ページヘッダー: 118,
  下端レコード: 110,
  上端レコード: 110,
  レコードの領域: 236,
  空き領域: 164,
  ページディレクトリ: 156,
  トレーラー: 96,
};

const steps: Record<string, Step> = {
  ファイルヘッダー: { kind: "field", name: "ファイルヘッダー" },
  ページヘッダー: { kind: "layout", name: "page-header" },
  下端レコード: { kind: "field", name: "下端レコード" },
  上端レコード: { kind: "field", name: "上端レコード" },
  レコードの領域: { kind: "field", name: "レコードの領域" },
  ページディレクトリ: { kind: "directory", name: "" },
};

const names = bandOf(layoutModel.layouts.page).cells.map(({ name }) => name as PartName);

/** The parts of a page from its first byte to its last. */
export const strip = names.map((name, at) => ({
  name,
  step: steps[name],
  box: {
    x: names.slice(0, at).reduce((sum, one) => sum + widths[one], 0),
    y: TOP,
    width: widths[name],
    height: BOX.height,
  },
}));

export const partBox = (name: PartName): Box => strip.find((part) => part.name === name)?.box ?? strip[0].box;

/** The left end of the record or of its slot, counted from the infimum. */
export const columnOf = (at: number): number => ROW + at * STEP;

/** The boxes of a node that open. The ends of the list open where they stand in the page. */
export function nodeOpenings(page: NodePage): Opening[] {
  return [
    ...strip.flatMap(({ step, box }) => (step === undefined ? [] : [{ step, box }])),
    ...chainOf(page).flatMap((name, at) =>
      isEnd(name) ? [] : [{ step: stepOf(name), box: { x: columnOf(at), y: LIST_TOP, ...BOX } }],
    ),
  ];
}
