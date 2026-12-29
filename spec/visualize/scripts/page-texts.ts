// Checks that texts.json lists the Japanese texts that a page shows (docs/verification.md, "Check of the texts on the
// pages"): the texts of the items of the models, and the texts written in the code of the pages.
// With `write`, writes the list instead.
import { existsSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { parseSync } from "vite-plus";
import { itemsOf, moduleOf, readModules } from "./check-coverage.ts";

/** The texts of one item of a model, or of one file of the code. */
export interface Place {
  /** The module that the texts are about. Undefined for a file that every module uses. */
  module?: string;
  texts: string[];
}

type Node = { type: string; [key: string]: unknown };

const JAPANESE = /[\p{Script=Hiragana}\p{Script=Katakana}\p{Script=Han}]/u;

/** Stands in a text for a value that the code puts there. */
const VALUE = "{…}";

/** The keys of an item that say where in the specification it comes from, and not what it states. */
const NOT_STATED = ["source"];

/** A string of an item that names a part of an item, like "attributes.状態". */
const PART = /^[a-z]\w*\./;

const isNode = (value: unknown): value is Node => typeof (value as Node | null)?.type === "string";

const childrenOf = (node: Node): Node[] =>
  Object.values(node)
    .flatMap((value) => (Array.isArray(value) ? value : [value]))
    .filter(isNode);

const unique = (texts: string[]): string[] =>
  [...new Set(texts.map((text) => text.replace(/\s+/g, " ").trim()))].filter((text) => JAPANESE.test(text));

/** The texts of an item of a model: its sentences, and the names that it uses as keys. */
export function textsOfItem(id: string, item: unknown): string[] {
  const collect = (value: unknown): string[] => {
    if (typeof value === "string") return PART.test(value) ? [] : [value];
    if (typeof value !== "object" || value === null) return [];
    if (Array.isArray(value)) return value.flatMap(collect);
    return Object.entries(value)
      .filter(([key]) => !NOT_STATED.includes(key))
      .flatMap(([key, child]) => [key, ...collect(child)]);
  };
  return unique([id, ...collect(item)]);
}

const templateText = (node: Node): string =>
  (node.quasis as { value: { cooked: string } }[]).map((quasi) => quasi.value.cooked).join(VALUE);

const isJsx = (node: Node): boolean => node.type === "JSXElement" || node.type === "JSXFragment";

const hasOwnText = (node: Node): boolean =>
  (node.children as Node[]).some((child) => child.type === "JSXText" && JAPANESE.test(child.value as string));

/** The text of an element as a reader sees it, with the text of the elements inside. */
function elementText(node: Node): string {
  if (node.type === "JSXText") return node.value as string;
  if (isJsx(node)) return (node.children as Node[]).map(elementText).join("");
  const inside = node.expression as Node;
  if (inside.type === "Literal") return String(inside.value);
  if (inside.type === "TemplateLiteral") return templateText(inside);
  return inside.type === "JSXEmptyExpression" ? "" : VALUE;
}

/** The nodes inside the element whose texts `elementText` does not have: the attributes, and what the values are made of. */
function outsideText(node: Node): Node[] {
  if (node.type === "JSXText") return [];
  if (isJsx(node)) {
    const attributes = node.type === "JSXElement" ? [node.openingElement as Node] : [];
    return [...attributes, ...(node.children as Node[]).flatMap(outsideText)];
  }
  const inside = node.expression as Node;
  if (inside.type === "Literal") return [];
  return inside.type === "TemplateLiteral" ? (inside.expressions as Node[]) : [inside];
}

/** The texts written in a file of the code. A sentence that elements cut (e.g. a bold word) is one text. */
export function textsOfCode(file: string, code: string): string[] {
  const { program, errors } = parseSync(file, code);
  if (errors.length > 0) throw new Error(`${file}: ${errors[0].message}`);
  const collect = (node: Node): string[] => {
    if (node.type === "ImportDeclaration") return [];
    if (node.type === "Literal") return typeof node.value === "string" ? [node.value] : [];
    if (node.type === "JSXText") return [node.value as string];
    if (node.type === "TemplateLiteral") return [templateText(node), ...(node.expressions as Node[]).flatMap(collect)];
    if (node.type === "Property" && isNode(node.key) && node.key.type === "Identifier" && !node.computed) {
      return [node.key.name as string, ...collect(node.value as Node)];
    }
    if (isJsx(node) && hasOwnText(node)) return [elementText(node), ...outsideText(node).flatMap(collect)];
    return childrenOf(node).flatMap(collect);
  };
  return unique(collect(program as unknown as Node));
}

const here = dirname(fileURLToPath(import.meta.url));
const site = join(here, "..");
const list = join(site, "texts.json");

function readModelTexts(module: string): [string, Place][] {
  const model = JSON.parse(readFileSync(join(site, "src/.generated", `${module}.json`), "utf8"));
  return itemsOf(model).map((name) => {
    const at = name.indexOf(".");
    const id = name.slice(at + 1);
    return [`${module}:${name}`, { module, texts: textsOfItem(id, model[name.slice(0, at)][id]) }];
  });
}

function readCodeTexts(): [string, Place][] {
  return readdirSync(join(site, "src"), { recursive: true, encoding: "utf8" })
    .filter((file) => /\.tsx?$/.test(file) && !/\.test\.|(^|\/)testing\//.test(file))
    .sort()
    .map((file) => {
      const page = /^pages\/([^/]+)\//.exec(file)?.[1];
      const texts = textsOfCode(file, readFileSync(join(site, "src", file), "utf8"));
      return [`src/${file}`, { module: page === undefined ? undefined : moduleOf(page), texts }];
    });
}

function readTexts(): string {
  const places = [...readModules().flatMap(readModelTexts), ...readCodeTexts()];
  return `${JSON.stringify(Object.fromEntries(places.filter(([, { texts }]) => texts.length > 0)), null, 2)}\n`;
}

if (import.meta.main) {
  const texts = readTexts();
  if (process.argv[2] === "write") {
    writeFileSync(list, texts);
  } else if (!existsSync(list) || readFileSync(list, "utf8") !== texts) {
    console.error("texts.json differs from the texts of the models and the pages; run: vp run write-texts");
    process.exitCode = 1;
  }
}
