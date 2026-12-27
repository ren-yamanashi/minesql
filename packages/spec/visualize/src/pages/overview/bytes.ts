import { bandOf, type Cell, partsOf } from "../layouts/band";
import { type Field, layoutModel } from "../layouts/layout-model";
import { insideOf, nameOf, titles } from "../layouts/view";
import type { TreeNode } from "../operate/tree";
import type { Step } from "./place";
import { keyText, nodePageOf } from "./sample";

export type ByteCell = Cell & { text?: string; opens?: Step };

/** `axis` is what the numbers over the cells count from, and `origin` how many cells stand before the origin of the record. */
export type Bytes = { title: string; axis?: string; cells: ByteCell[]; origin?: number };

const listed = (title: string, values: Record<string, string> = {}): string[] =>
  Object.keys(values).length === 0
    ? []
    : [
        `${title}: ${Object.entries(values)
          .map(([value, meaning]) => `${value} = ${meaning}`)
          .join("、")}`,
      ];

const textOf = ({ meaning, when, values, flags }: Field): string | undefined =>
  [
    // Where the inside can be opened, the model may repeat its title here
    ...(meaning === undefined || titles.includes(meaning) ? [] : [meaning]),
    ...(when === undefined ? [] : [`あるとき: ${when}`]),
    ...listed("値", values),
    ...listed("印", flags),
  ].join("。") || undefined;

function opensOf(layout: string, field: Field): Step | undefined {
  if (layout === "page" && field.name === "ページディレクトリ") return { kind: "directory", name: "" };
  const inside = insideOf(layout, field.name).find(({ part }) => part === undefined);
  if (inside !== undefined) return { kind: "layout", name: inside.child };
  return layout === "page" && field.parts !== undefined ? { kind: "field", name: field.name } : undefined;
}

function cellsOf(layout: string): ByteCell[] {
  const { fields } = layoutModel.layouts[layout];
  return bandOf(layoutModel.layouts[layout]).cells.map((cell) => {
    const field = fields.find(({ name }) => name === cell.name);
    return field === undefined ? cell : { ...cell, text: textOf(field), opens: opensOf(layout, field) };
  });
}

function layoutBytes(id: string): Bytes {
  const { base, direction } = layoutModel.layouts[id];
  return {
    title: nameOf(id),
    axis: `${base}から${direction === "backward" ? "前へ" : ""}数えた位置`,
    cells: cellsOf(id),
  };
}

/** The model has no layout for the inside of a node pointer, and says what is in it with the kind of the record. */
const POINTER: ByteCell[] = [
  { name: "境界キー", kind: "unstated", size: "キーのカラムの長さ", position: "", text: "子ノードにあるキーの下限" },
  {
    name: "子ノードのページ番号",
    kind: "fixed",
    bits: 32,
    size: "4 バイト",
    position: "",
    text: "降りる先の子ノード",
  },
];

/** A record keeps its header and lengths before its origin, and its columns after it. */
function recordBytes(name: string, node: TreeNode): Bytes {
  const isPointer = node.level > 0;
  const before = cellsOf("before-origin").filter(({ kind }) => kind !== "empty");
  const after = isPointer ? POINTER : cellsOf("clustered-record");
  return {
    title: `${isPointer ? "ノードポインタ" : "レコード"} ${keyText(Number(name))}`,
    cells: [...before, ...after].map((cell) => ({ ...cell, start: undefined })),
    origin: before.length,
  };
}

function directoryBytes(node: TreeNode): Bytes {
  const { slots } = nodePageOf(node);
  const nameOfOwner = (owner: number | string): string =>
    owner === "infimum"
      ? "下端レコード"
      : owner === "supremum"
        ? "上端レコード"
        : `${keyText(Number(owner))} のレコード`;
  return {
    title: "ページディレクトリ",
    axis: "← スロットが増えると、ページの先頭の方向へ伸びる",
    cells: slots
      .map(({ owner }, at): ByteCell => {
        const text = `${nameOfOwner(owner)}の起点の位置`;
        return { name: `スロット ${at}`, kind: "fixed", bits: 16, size: "2 バイト", position: "", text };
      })
      .reverse(),
  };
}

function fieldBytes(name: string): Bytes {
  const field = layoutModel.layouts.page.fields.find((one) => one.name === name);
  const header: Step = { kind: "layout", name: "record-header" };
  return {
    title: name,
    cells: (field === undefined ? [] : partsOf(field)).map((cell) =>
      cell.name === "レコードヘッダー"
        ? { ...cell, opens: header }
        : { ...cell, text: cell.value === undefined ? undefined : `値は ${cell.value}` },
    ),
  };
}

export function bytesOf(step: Step, node: TreeNode): Bytes {
  switch (step.kind) {
    case "layout":
      return step.name in layoutModel.layouts ? layoutBytes(step.name) : layoutBytes("page");
    case "field":
      return fieldBytes(step.name);
    case "record":
      return recordBytes(step.name, node);
    case "directory":
      return directoryBytes(node);
  }
}
