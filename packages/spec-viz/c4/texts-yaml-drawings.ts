import { entries, isRecord, text, textList, textMapping } from "./yaml-values.ts";

/** How the page draws a class diagram of models/ (see site/models.ts). */
export interface ClassTexts {
  title: string;
  /** The element of the page's diagrams each class is drawn like (in its color), keyed by the class's name. */
  elements: Record<string, string>;
  /** The section whose items describe each class (shown on hover and focus), keyed by the class's name. */
  described: Record<string, string>;
  /** The first words of the items of the described sections that the drawings show, left out of the descriptions. */
  read: string[];
}

/** A table the reader picks a row of by choosing a value of each column of `inputs` (see site/choices.ts). */
export interface ChoiceTexts {
  /** Empty when the page shows no title above the table. */
  title: string;
  /** The headers of the columns the reader chooses a value of, as the specification writes them; the others are the result. */
  inputs: string[];
  /** The first words of the item of the table's section that says what the table lists, shown above the table. */
  intro?: string;
}

/** A span of the stages of an interval diagram: from a stage to another (the same one when `to` is left out), or a point at a stage. */
export type IntervalSpan = { from: string; to?: string } | { at: string };

/**
 * The stages of something's life drawn side by side, and the spans of them each item of a section's list guards (see
 * site/intervals.ts).
 */
export interface IntervalTexts {
  title: string;
  stages: string[];
  /** The first and the last of the stages that repeat. */
  repeat?: { from: string; to: string };
  /** The spans each item guards, keyed by the item's name (`名前: 説明`). */
  spans: Record<string, IntervalSpan[]>;
}

export function classTexts(value: unknown, where: string): Record<string, ClassTexts> {
  return entries(value, where, ["title", "elements", "described", "read"], (entry, at) => ({
    title: text(entry["title"], `${at} title`),
    elements: textMapping(entry["elements"], `${at} elements`),
    described: textMapping(entry["described"], `${at} described`),
    read: entry["read"] === undefined ? [] : textList(entry["read"], `${at} read`),
  }));
}

export function choiceTexts(value: unknown, where: string): Record<string, ChoiceTexts> {
  return entries(value, where, ["title", "inputs", "intro"], (entry, at) => ({
    title: text(entry["title"], `${at} title`),
    inputs: textList(entry["inputs"], `${at} inputs`),
    ...(entry["intro"] === undefined ? {} : { intro: text(entry["intro"], `${at} intro`) }),
  }));
}

export function intervalTexts(value: unknown, where: string): Record<string, IntervalTexts> {
  return entries(value, where, ["title", "stages", "repeat", "spans"], (entry, at) => {
    const repeat = entry["repeat"];
    if (repeat !== undefined && !isRecord(repeat)) throw new Error(`${at} repeat: not a mapping`);
    const spans = entry["spans"];
    if (!isRecord(spans)) throw new Error(`${at} spans: not a mapping`);
    return {
      title: text(entry["title"], `${at} title`),
      stages: textList(entry["stages"], `${at} stages`),
      ...(repeat === undefined
        ? {}
        : { repeat: { from: text(repeat["from"], `${at} repeat from`), to: text(repeat["to"], `${at} repeat to`) } }),
      spans: Object.fromEntries(
        Object.entries(spans).map(([name, list]) => [name, intervalSpans(list, `${at} spans ${name}`)]),
      ),
    };
  });
}

/** Lists of words keyed by an id (`notes`: the first words of the items shown below a diagram). */
export function wordLists(value: unknown, where: string): Record<string, string[]> {
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  return Object.fromEntries(Object.entries(value).map(([id, list]) => [id, textList(list, `${where} ${id}`)]));
}

function intervalSpans(value: unknown, where: string): IntervalSpan[] {
  if (!Array.isArray(value)) throw new Error(`${where}: not a list`);
  return value.map((span, index) => {
    const at = `${where} ${index}`;
    if (!isRecord(span)) throw new Error(`${at}: not a mapping`);
    const keys = Object.keys(span).sort().join(" ");
    if (keys === "at") return { at: text(span["at"], `${at} at`) };
    if (keys === "from") return { from: text(span["from"], `${at} from`) };
    if (keys === "from to") return { from: text(span["from"], `${at} from`), to: text(span["to"], `${at} to`) };
    throw new Error(`${at}: give either at, or from with or without to`);
  });
}
