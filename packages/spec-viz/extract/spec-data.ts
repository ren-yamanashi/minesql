import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { componentDiagram } from "./components.ts";
import { sectionLines } from "./markdown.ts";
import { type ModuleEntry, moduleEntries, overview } from "./overview.ts";
import { partDescription, storageParts } from "./storage.ts";
import type { ModuleView, SpecData } from "./types.ts";

/** The storage engine has no diagram of its own: its view lists the parts of its README. */
const storageDir = "011_storage";

const read = (path: string) => readFileSync(path, "utf8");

/** The diagram data of the specification at `specRoot` (docs/specification). */
export function specData(specRoot: string): SpecData {
  const readme = read(join(specRoot, "README.md"));
  const entries = moduleEntries(readme);
  const { diagram, modulesByNode } = overview(readme, entries);
  const modules: Record<string, ModuleView> = {};
  for (const [nodeId, entry] of modulesByNode) {
    const view = moduleView(specRoot, entry, entries);
    if (view) modules[nodeId] = view;
  }
  return { overview: diagram, modules };
}

function moduleView(specRoot: string, entry: ModuleEntry, entries: ModuleEntry[]): ModuleView | undefined {
  const { dir } = entry;
  if (!dir || !existsSync(join(specRoot, dir))) return undefined;
  if (dir === storageDir) return storageView(specRoot, entry);
  for (const document of moduleDocuments(join(specRoot, dir))) {
    const section = sectionLines(read(join(specRoot, dir, document)), "構成要素");
    if (section) {
      return {
        name: entry.name,
        dir,
        sources: [`${dir}/${document}`],
        diagram: componentDiagram(section, entries),
      };
    }
  }
  return undefined;
}

/**
 * The module's documents in the order its README lists them, then the other Markdown files of the directory by name.
 * The first one with a 構成要素 section is the module's diagram.
 */
export function moduleDocuments(dir: string): string[] {
  const files = readdirSync(dir).filter((file) => file.endsWith(".md") && file !== "README.md");
  const readmePath = join(dir, "README.md");
  const listed = existsSync(readmePath)
    ? [...read(readmePath).matchAll(/\]\(\.\/([^/)]+\.md)\)/g)].flatMap((match) => (match[1] ? [match[1]] : []))
    : [];
  const ordered = listed.filter((file) => files.includes(file));
  return [...ordered, ...files.filter((file) => !ordered.includes(file)).sort()];
}

function storageView(specRoot: string, entry: ModuleEntry): ModuleView {
  const parts = storageParts(read(join(specRoot, storageDir, "README.md")));
  return {
    name: entry.name,
    dir: storageDir,
    sources: [`${storageDir}/README.md`, ...parts.map((part) => `${storageDir}/${part.dir}/README.md`)],
    diagram: {
      nodes: parts.map((part) => {
        const partReadme = join(specRoot, storageDir, part.dir, "README.md");
        return {
          id: part.dir,
          label: part.name,
          kind: "node",
          description: existsSync(partReadme) ? partDescription(read(partReadme)) : [],
        };
      }),
    },
  };
}
