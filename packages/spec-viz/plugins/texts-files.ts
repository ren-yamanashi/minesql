import { existsSync, mkdirSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseTexts, printTexts } from "../c4/texts-yaml.ts";
import type { PageTexts } from "../c4/texts.ts";

/**
 * The texts of the diagrams: `<view id>.yaml` for each page, and for each child page a file at its path under the
 * directory of its module's page (`<module>/<name>.yaml`, `<module>/<name>/<name>.yaml`, `<module>/reference/<name>.yaml`).
 */
export const textsDir = resolve(fileURLToPath(new URL(".", import.meta.url)), "../texts");

/**
 * The texts of every page in the directory, keyed by the view's id, and of each child page the pages' `children` name,
 * down the child pages, keyed by `<page>/<name>`. Throws when a child page has no file, or a file under a page's
 * directory is the texts of no child page.
 */
export function readTexts(dir: string): Record<string, PageTexts> {
  const pages: Record<string, PageTexts> = Object.fromEntries(
    readdirSync(dir)
      .filter((file) => file.endsWith(".yaml"))
      .map((file) => [file.slice(0, -".yaml".length), parseTexts(readFileSync(join(dir, file), "utf8"), file)]),
  );
  const read: Record<string, PageTexts> = {};
  const readChildren = (page: string, texts: PageTexts) => {
    for (const name of Object.keys(texts.children ?? {})) {
      const id = `${page}/${name}`;
      const file = `${id}.yaml`;
      if (!existsSync(join(dir, file))) throw new Error(`${file}: the child page ${name} of ${page} has no file`);
      read[id] = parseTexts(readFileSync(join(dir, file), "utf8"), file);
      readChildren(id, read[id]);
    }
  };
  for (const [page, texts] of Object.entries(pages)) {
    readChildren(page, texts);
    const own = join(dir, page);
    const files = existsSync(own) ? readdirSync(own, { recursive: true, encoding: "utf8" }) : [];
    const unnamed = files.filter((file) => file.endsWith(".yaml") && !(`${page}/${file.slice(0, -5)}` in read));
    if (unnamed.length > 0) throw new Error(`${page}/${unnamed.join(", ")}: no child page of ${page} has this file`);
  }
  return { ...pages, ...read };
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
