import { models, REDO } from "../../model/model";
import type { Field, Layout } from "../layouts/layout-model";
import { linesOf } from "../questions/rule-lines";
import { places } from "../redo-questions/places";
import type { Example, Lookup, Quantity } from "../rules/model";
import { exampleText } from "./example-text";

type NotedLayout = Layout & { notes?: string[]; quantities?: Quantity[]; examples?: Example[] };

const model = models[REDO] as unknown as {
  layouts: Record<string, NotedLayout>;
  elements: Record<string, { name: string }>;
  rules: { "record-types": Lookup };
};

/** One band without the links between the bands: what it is called, its fields, and what holds for all of them. */
export type Band = { title: string; base: string; fields: Field[]; notes: string[] };

/** The types of a redo log record whose body has a figure, by their name in the address. */
export const recordTypes = { insert: "レコードの挿入", update: "その場での更新" } as const;

export type RecordType = keyof typeof recordTypes;

const LOG_BLOCKS = "ログブロックの並び";
const OTHER_BYTES = "ほかのバイト";
const PER_FIELD = "フィールドごと";

/** The rule that says what a field is for, where the model gives the field no meaning. */
const explainedBy: Record<string, Record<string, string>> = {
  "file-header": { 暗号化の情報: "no-encryption-block", [LOG_BLOCKS]: "log-block-size" },
  "record-head": { フラグ: "apply-system-columns", レコードの位置: "record-positions" },
};

function explained(id: string, name: string): string | undefined {
  const rule = explainedBy[id]?.[name];
  if (rule === undefined) return undefined;
  const lines = linesOf(places.rules.ruleOf(rule)!);
  return lines.map(({ when, then }) => (when === undefined ? then : `${when} → ${then}`)).join("、");
}

const quantityOf = (id: string, subject: string): number =>
  Number(model.layouts[id].quantities?.find((quantity) => quantity.subject === subject)?.value);

const HEADER_SIZE = quantityOf("file-header", "ファイルヘッダーの大きさ");
export const BLOCK_SIZE = HEADER_SIZE / quantityOf("file-header", "ファイルヘッダーのブロックの数");

/** The model places the fields of the file header by the numbers of their blocks, and one of them is in two blocks. */
function fileFields(): Field[] {
  const blocks = model.layouts["file-header"].fields.flatMap((field) => {
    const numbers = [...String(field.at).matchAll(/\d+/g)];
    const meaning = field.meaning ?? explained("file-header", field.name);
    return numbers.map(([block]): Field => ({
      ...field,
      name: field.name === `ブロック ${block}` ? field.name : `${field.name} (ブロック ${block})`,
      at: Number(block) * BLOCK_SIZE,
      size: BLOCK_SIZE,
      // What the field says of its blocks together needs their numbers once each block has a row of its own
      meaning: numbers.length === 1 ? meaning : `${String(field.at)} に${meaning}`,
    }));
  });
  const rest: Field = {
    name: LOG_BLOCKS,
    at: HEADER_SIZE,
    size: `${BLOCK_SIZE} × ログブロックの数`,
    unit: "byte",
    meaning: explained("file-header", LOG_BLOCKS),
  };
  return [...blocks.sort((a, b) => Number(a.at) - Number(b.at)), rest];
}

/** What follows the head of a record, from the sentence of the rule, like "インデックスの情報、フラグ (1)". */
function bodyFields(body: string, from: number): Field[] {
  return body.split("、").map((text, at) => {
    const [, name, size] = /^(.+?)(?: \((\d+)\))?$/.exec(text)!;
    return {
      name,
      at: { order: from + at },
      size: size === undefined ? "可変" : Number(size),
      unit: "byte",
      meaning: explained("record-head", name),
    };
  });
}

function recordFields(type: RecordType): Field[] {
  const [typeField, ...page] = model.layouts["record-head"].fields;
  const [value, body] = model.rules["record-types"].rows.find(({ key }) => key[0] === recordTypes[type])!.value;
  const head = [{ ...typeField, values: { [value]: recordTypes[type] } }, ...page];
  return [...head, ...bodyFields(body, head.length + 1)];
}

/** Fills the bytes between the fields that the model places by number, since the band would show them side by side. */
function withOtherBytes({ fields, notes }: NotedLayout): Field[] {
  let end = 0;
  return fields.flatMap((field) => {
    if (typeof field.at !== "number") return [field];
    const gap: Field = {
      name: OTHER_BYTES,
      at: end,
      size: field.at - end,
      unit: "byte",
      meaning: notes?.find((note) => note.startsWith(OTHER_BYTES)) ?? "中身の記載なし",
    };
    end = field.at + Number(field.size);
    return gap.size === 0 ? [field] : [gap, field];
  });
}

function notesOf({ fields, notes = [], quantities = [], examples = [] }: NotedLayout): string[] {
  const repeated = fields.find(({ when }) => when === PER_FIELD);
  return [
    ...notes.filter((note) => !note.startsWith(OTHER_BYTES)),
    ...(quantities.some(({ rounding }) => rounding === "floor") ? ["割り算は小数を切り捨てる"] : []),
    ...examples.map(exampleText),
    ...(repeated === undefined ? [] : [`「${repeated.name}」から後ろの欄は、フィールドごとに繰り返す`]),
  ];
}

/** The condition of a field that is repeated is not one that it can fail to meet, so it is said as a meaning. */
export function shownField(field: Field): Field {
  if (field.when !== PER_FIELD) return field;
  const { when, meaning, ...rest } = field;
  return { ...rest, meaning: [meaning, `${when}に置く`].filter((text) => text !== undefined).join("。") };
}

export function bandAt(id: string, type: RecordType): Band {
  const layout = model.layouts[id];
  const notes = notesOf(layout);
  if (id === "file-header") {
    const { base } = model.layouts["file-header-block-0"];
    return { title: model.elements["redo.logFile"].name, base, fields: fileFields(), notes };
  }
  if (id === "record-head") {
    const across =
      "1 つのデータ部に複数の redo ログレコードが入り、1 つの redo ログレコードがログブロックの境目をまたぐこともある";
    const title = model.elements["redo.record"].name;
    return { title, base: layout.base, fields: recordFields(type), notes: [...notes, across] };
  }
  // The heading of the table puts "の欄" after the title, so what is in brackets becomes a note
  const [, title, inBrackets] = /^(.+?)(?: \((.+)\))?$/.exec(layout.name)!;
  return {
    title,
    base: layout.base,
    fields: withOtherBytes(layout),
    notes: inBrackets === undefined ? notes : [inBrackets, ...notes],
  };
}
