import { existsSync, mkdirSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseTexts, printTexts } from "../c4/texts-yaml.ts";
import type { PageTexts } from "../c4/texts.ts";

/** The texts of the diagrams: `<view id>.yaml` for each page. */
export const textsDir = resolve(fileURLToPath(new URL(".", import.meta.url)), "../texts");

/** The texts of every page in the directory, keyed by the view's id. */
export function readTexts(dir: string): Record<string, PageTexts> {
  return Object.fromEntries(
    readdirSync(dir)
      .filter((file) => file.endsWith(".yaml"))
      .map((file) => [file.slice(0, -".yaml".length), parseTexts(readFileSync(join(dir, file), "utf8"), file)]),
  );
}

/** Writes the texts of the pages that have no file yet (a file already written is edited by hand); returns them. */
export function writeNewTexts(dir: string, texts: Record<string, PageTexts>): string[] {
  mkdirSync(dir, { recursive: true });
  return Object.entries(texts).flatMap(([viewId, page]) => {
    const file = `${viewId}.yaml`;
    if (existsSync(join(dir, file))) return [];
    writeFileSync(join(dir, file), printTexts(page));
    return [file];
  });
}
