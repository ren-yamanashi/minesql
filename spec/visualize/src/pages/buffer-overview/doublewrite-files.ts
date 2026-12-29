import { BUFFER, models } from "../../model/model";
import { bufferRules } from "../buffer-operate/model-text";
import type { Form, Link, Lookup, LookupRow, RuleBody } from "../rules/model";

type Linked = { links?: Link[] };
type Element = Linked & { kinds?: Record<string, object> };
type Flow = { name: string; steps: Record<string, Linked & { actor?: string }> };

// The types inferred from the JSON are those of another module's elements and flows
const elements = models[BUFFER].elements as unknown as Record<string, Element>;
const flows = models[BUFFER].flows as unknown as Record<string, Flow>;

const FILE = "buffer.doublewrite.file";

function found<Value>(value: Value | undefined, what: string): Value {
  if (value === undefined) throw new Error(`not in the model: ${what}`);
  return value;
}

const isShape = <Shape extends Form>(
  rule: RuleBody | undefined,
  shape: Shape,
): rule is Extract<RuleBody, { shape: Shape }> => rule?.shape === shape;

function ruleOf<Shape extends Form>(id: string, shape: Shape): Extract<RuleBody, { shape: Shape }> {
  const rule: RuleBody | undefined = bufferRules[id];
  if (!isShape(rule, shape)) throw new Error(`not in the model: ${shape} ${id}`);
  return rule;
}

const place = ruleOf("dblwr-place", "invariant");
const names = ruleOf("dblwr-file-names", "invariant");
const usages = ruleOf("dblwr-files", "lookup");
const count = ruleOf("dblwr-segments", "formula");
const segment = ruleOf("dblwr-segment-pages", "invariant");
const single = ruleOf("dblwr-single-slots", "invariant");
const sizes = ruleOf("dblwr-file-size", "lookup");
const config = ruleOf("dblwr-config", "lookup");

function quantityOf(rule: RuleBody, subject: string): number {
  const value = rule.quantities?.find((quantity) => quantity.subject === subject)?.value;
  if (typeof value !== "number") throw new Error(`not in the model: ${subject}`);
  return value;
}

function without(text: string, ending: string): string {
  if (!text.endsWith(ending)) throw new Error(`not in the model: ${ending} of ${text}`);
  return text.slice(0, -ending.length);
}

/** Where the files are, as the model names the default of the setting. */
export const DIRECTORY_NAME = found(
  config.rows.find(({ key }) => key[0] === "ファイルのディレクトリ")?.value[0],
  "the directory of the files",
);

/** A part of a file for the pages written together, which the model names by the rule of its count. */
export const SEGMENT = without(count.name, "の数");

const [slots] = single.quantities ?? [];

/** The part of a file for the pages written one at a time. */
export const SLOTS = found(slots?.subject, "the slots of single pages");

/** A stretch of pages of a file, with the page of the file it starts at. */
export type Region = { name: string; from: number; pages: number };

export type DoublewriteFile = {
  name: string;
  /** What the model says the file is for. */
  kind: string;
  /** The write whose copies go to the file. */
  write: string;
  regions: Region[];
  /** The formula of the size, and its value under what the model gives as an example. */
  size: { formula: string; given: string; expression: string; total: string };
};

const fileNames = [...names.statement.matchAll(/`([^`]+)`/g)].map(([, name]) => name);

/** The numbers in the name of a file, which are the page size and the number of the file. */
const numbersOf = (name: string): number[] => (name.match(/\d+/g) ?? []).map(Number);

/** What is left of the number of a file divided by 2, by what the model calls the files with it. */
const REMAINDERS: Record<string, number | undefined> = { 番号が偶数のファイル: 0, 番号が奇数のファイル: 1 };

/** The row of a table that the model links to a kind of file. */
function rowOfKind(table: Lookup, kind: string): LookupRow {
  const link = table.links?.find(({ to, part }) => to === `elements.${FILE}` && part === `kinds.${kind}`);
  return found(
    table.rows.find(({ key }) => `rows.${key[0]}` === link?.from),
    `${kind} in ${table.name}`,
  );
}

const segmentCount = quantityOf(count, "各ファイルの区画の数");
const segmentPages = quantityOf(segment, "1 つの区画のページ数の既定");
const slotPages = quantityOf(single, SLOTS);

function regionsOf(kind: string): Region[] {
  const segments = Array.from({ length: segmentCount }, (_, at) => ({
    name: SEGMENT,
    from: at * segmentPages,
    pages: segmentPages,
  }));
  const hasSlots = single.links?.some(({ part }) => part === `kinds.${kind}`) ?? false;
  return hasSlots ? [...segments, { name: SLOTS, from: segmentCount * segmentPages, pages: slotPages }] : segments;
}

function fileOf(kind: string): DoublewriteFile {
  const remainder = found(REMAINDERS[rowOfKind(usages, kind).key[0]], `the numbers of the files of ${kind}`);
  const size = rowOfKind(sizes, kind);
  const [example] = size.examples ?? [];
  const [step] = example?.steps ?? [];
  if (typeof step !== "object") throw new Error(`not in the model: the size of the file of ${kind}`);
  return {
    name: found(
      fileNames.find((name) => numbersOf(name)[1] % 2 === remainder),
      `the file of ${kind}`,
    ),
    kind,
    write: without(kind, "用"),
    regions: regionsOf(kind),
    size: {
      formula: size.value[0],
      given: example.given,
      expression: found(step.expression, "the size by the default values"),
      total: String(found(step.equals, "the size by the default values")),
    },
  };
}

/** The files in the order of the model, each with its parts from the first page to the last. */
export const files: DoublewriteFile[] = Object.keys(found(elements[FILE].kinds, "the kinds of the files")).map(fileOf);

const actorOf = (flow: string): string =>
  found(Object.values(flows[flow].steps).find(({ actor }) => actor !== undefined)?.actor, `who does ${flow}`);

/** The thread that writes the pages of the two lists together. */
export const CLEANER = actorOf("batch-write");

/** The thread that writes one page by itself, and what the model calls that write. */
export const SINGLE = { thread: actorOf("single-page-flush"), write: flows["single-page-flush"].name };

const sentences = (...texts: string[]): string => texts.map((text) => text.replaceAll("`", "")).join("。");

/** What the picture of the files shows for the mark beside each name, in the sentences of the model. */
export const doublewriteTexts: Record<string, string> = {
  [DIRECTORY_NAME]: place.statement,
  ...Object.fromEntries(
    files.map(({ name, kind }) => {
      const { key, value } = rowOfKind(usages, kind);
      return [name, sentences(names.statement, ...(names.notes ?? []), `${key[0]}は、${value[0]}`)];
    }),
  ),
  [SEGMENT]: sentences(...(count.notes ?? []), `${count.name} = ${count.expression}`, segment.statement),
  [SLOTS]: single.statement,
};
