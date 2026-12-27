import { bandOf } from "../layouts/band";
import { type Field, layoutModel } from "../layouts/layout-model";
import { chainOf, type NodePage } from "../operate/node/node-page";
import type { Box } from "../../map/view";
import { opensOf } from "./bytes";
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

/** What opens when the reader comes closer to the field, or undefined when the model tells no more about it. */
function openingOf(field: Field): Step | undefined {
  const { elements, relations } = layoutModel;
  const id = field.element;
  const layout = opensOf("page", field);
  if (layout !== undefined || id === undefined) return layout;
  if (Object.values(elements).some(({ parent }) => parent === id)) return { kind: "directory", name: "" };
  const isTold = elements[id].attributes !== undefined || Object.values(relations).some(({ from }) => from === id);
  return isTold ? { kind: "field", name: field.name } : undefined;
}

const steps = Object.fromEntries(layoutModel.layouts.page.fields.map((field) => [field.name, openingOf(field)]));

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
