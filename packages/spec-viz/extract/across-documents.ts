import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { unshownDocuments } from "./coverage-sections.ts";
import { documentTitle } from "./markdown.ts";
import { moduleDocuments } from "./spec-data.ts";
import type { ModuleEntry, ModuleSpec } from "./types.ts";

/** The slug of a directory or a document of the specification's root: its name without its number and `.md`. */
const slugOf = (name: string) => name.replace(/^\d+_/, "").replace(/\.md$/, "");

/**
 * The documents of the specification that no module's directory holds, each shown by a page of its own at `/<slug>`
 * (the error list, the glossary): a directory at the specification's root the module table names no module in, whose
 * page shows its documents and whose directories under it hold the documents of its child pages, and a Markdown file at
 * the root other than README.md (the overview's) and those the site does not show. Each page is titled with the title of its first document, in the
 * order of the names. Throws, listing every mismatch, when a directory has no document, or two pages, or a page and a
 * module, take one path.
 */
export function acrossModules(specRoot: string, entries: ModuleEntry[]): ModuleSpec[] {
  const named = new Set(entries.flatMap((entry) => (entry.dir ? [entry.dir] : [])));
  const taken = new Set([...named].map(slugOf));
  const errors: string[] = [];
  const modules: ModuleSpec[] = [];
  const found = readdirSync(specRoot, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name));
  for (const entry of found) {
    const directory = entry.isDirectory();
    const shown = entry.name.endsWith(".md") && entry.name !== "README.md" && !unshownDocuments.has(entry.name);
    if (directory ? named.has(entry.name) : !shown) continue;
    const slug = slugOf(entry.name);
    const documents = directory
      ? moduleDocuments(join(specRoot, entry.name)).map((file) => `${entry.name}/${file}`)
      : [entry.name];
    const [first] = documents;
    if (first === undefined) {
      errors.push(`${entry.name}: no document for the page /${slug}`);
      continue;
    }
    if (taken.has(slug)) {
      errors.push(`${entry.name}: another page or a module takes the path /${slug}`);
      continue;
    }
    taken.add(slug);
    const title = documentTitle(readFileSync(join(specRoot, first), "utf8")) ?? first;
    modules.push({
      entry: { name: title, description: "", dir: directory ? entry.name : undefined },
      slug,
      overviewId: "",
      sources: documents,
      parts: [],
      ...(directory ? {} : { documents }),
    });
  }
  if (errors.length > 0) throw new Error(`the specification's documents outside the modules:\n${errors.join("\n")}`);
  return modules;
}
