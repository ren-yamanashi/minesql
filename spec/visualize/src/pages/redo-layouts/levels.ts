import { href } from "../../route/route";
import { bandOf, byteRange, type Cell } from "../layouts/band";
import type { Field } from "../layouts/layout-model";
import type { Level, LevelCell } from "../layouts/levels";
import { bandAt, type RecordType, recordTypes, shownField } from "./bands";

/** The layout inside a field, by the layout that has the field. The links of the model name the layouts and not the fields. */
export const insides: Record<string, Record<string, string>> = {
  "file-header": {
    "ブロック 0": "file-header-block-0",
    "チェックポイントの欄 (ブロック 1)": "checkpoint-block",
    "チェックポイントの欄 (ブロック 3)": "checkpoint-block",
    ログブロックの並び: "log-block",
  },
  "log-block": { データ部: "record-head" },
  "record-head": {
    インデックスの情報: "index-info",
    システムカラムの値: "system-columns",
    挿入の中身: "insert-body",
    更新の中身: "update-body",
  },
  "index-info": { 行バージョンの情報: "row-version-info" },
};

export type Place = { type?: string; open?: string; field?: string };

const typeOf = ({ type }: Place): RecordType =>
  type !== undefined && Object.hasOwn(recordTypes, type) ? (type as RecordType) : "insert";

const linkTo = (type: RecordType, open: string[], field?: string): string =>
  href("redo-layouts", {
    type: type === "insert" ? undefined : type,
    open: open.length === 0 ? undefined : open.join("/"),
    field,
  });

/** The layouts from the file down to the last field that the place opens, each with the field that opens it. */
function trailOf(place: Place): { id: string; opener?: string }[] {
  const type = typeOf(place);
  const trail: { id: string; opener?: string }[] = [{ id: "file-header" }];
  for (const name of place.open?.split("/") ?? []) {
    const { id } = trail[trail.length - 1];
    // The body of a record has a field of one type only
    const inside = bandAt(id, type).fields.some((field) => field.name === name) ? insides[id]?.[name] : undefined;
    if (inside === undefined) break;
    trail.push({ id: inside, opener: name });
  }
  return trail;
}

export const lowestLayout = (place: Place): string => trailOf(place).at(-1)!.id;

function whereOf(cell: Cell, { at }: Field): string {
  return byteRange(cell) ?? (typeof at === "object" ? `${at.order} 番目の欄` : cell.position);
}

function levelAt(id: string, path: string[], next: string | undefined, type: RecordType, selected?: string): Level {
  const { title, base, fields, notes } = bandAt(id, type);
  const cells = bandOf({ base, fields }).cells.map((cell, at): LevelCell => {
    const inside = insides[id]?.[cell.name];
    const isOpen = inside !== undefined && cell.name === next;
    const target = inside === undefined || isOpen ? path : [...path, cell.name];
    return {
      ...cell,
      field: shownField(fields[at]),
      where: whereOf(cell, fields[at]),
      inside: inside === undefined ? undefined : isOpen ? "open" : "closed",
      href: linkTo(type, target, inside === undefined ? cell.name : undefined),
      isSelected: next === undefined && cell.name === selected,
    };
  });
  const choices = (Object.keys(recordTypes) as RecordType[]).map((one) => ({
    name: recordTypes[one],
    href: linkTo(one, path),
    isCurrent: one === type,
  }));
  return {
    id: path.join("/"),
    title,
    base,
    cells,
    choices: id === "record-head" ? choices : [],
    inAddressOrder: true,
    notes,
  };
}

/** The bands from the redo log file down to the last field that the place opens. */
export function levelsOf(place: Place): Level[] {
  const trail = trailOf(place);
  const path = trail.flatMap(({ opener }) => (opener === undefined ? [] : [opener]));
  return trail.map(({ id }, depth) => levelAt(id, path.slice(0, depth), path[depth], typeOf(place), place.field));
}
