import type { SitePage } from "../site/pages.ts";

/**
 * The keys of a page whose strings are not counted as its words: ids and references to sections, drawings, pages and
 * items, the kinds of nodes and drawings, the places of the sources it links to (`url`, `file`), colors, and the words
 * of a claim joined for its filter. Some of them also hold objects with words (`after` the blocks after a part, `block`
 * the labels of a loop, `start` the first state of a scenario), which are read as any others.
 */
const notWords = new Set([
  "after",
  "anchor",
  "block",
  "color",
  "draw",
  "drawn",
  "drawnTables",
  "element",
  "end",
  "ends",
  "file",
  "from",
  "id",
  "key",
  "kind",
  "lang",
  "mapView",
  "opens",
  "opensPage",
  "parent",
  "participant",
  "path",
  "search",
  "side",
  "start",
  "style",
  "target",
  "to",
  "type",
  "unit",
  "url",
  "viewId",
]);
/** The keys whose objects map the ids of sections to the ids of the places that show them, left out whole. */
const idMaps = new Set(["anchors"]);

/**
 * The words of a page in the order the page keeps them, each as `<key>: <words>` under the key that holds them. Words
 * of more than one line go on in lines indented by two spaces. Numbers and flags are left out.
 */
export function pageWords(page: SitePage): string[] {
  return wordsOf(page, undefined);
}

function wordsOf(value: unknown, key: string | undefined): string[] {
  if (key !== undefined && idMaps.has(key)) return [];
  if (typeof value === "string") return key === undefined || notWords.has(key) ? [] : wordLines(key, value);
  if (Array.isArray(value)) return value.flatMap((item) => wordsOf(item, key));
  if (value === null || typeof value !== "object") return [];
  return Object.entries(value).flatMap(([own, item]) => wordsOf(item, own));
}

function wordLines(key: string, words: string): string[] {
  const [first = "", ...rest] = words.split("\n");
  return [`${key}: ${first}`, ...rest.map((line) => `  ${line}`)].map((line) => line.trimEnd());
}
