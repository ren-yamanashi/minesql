import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { componentSection } from "./components.ts";
import { parseFlowchart } from "./flowchart.ts";
import { findByLabel } from "./labels.ts";
import { documentTitle } from "./markdown.ts";
import { moduleEntries, overviewSource } from "./overview.ts";
import { partDescription, partDiagramErrors, partRelationSources, storageParts } from "./storage.ts";
import type { ModuleEntry, ModuleSpec, SpecData, TitledFlowchart } from "./types.ts";

/** The storage engine has no 構成要素 section: its parts are the parts its README lists. */
export const storageDir = "011_storage";

const read = (path: string) => readFileSync(path, "utf8");

/** What the site draws from the specification at `specRoot` (docs/specification). */
export async function specData(specRoot: string): Promise<SpecData> {
  const readme = read(join(specRoot, "README.md"));
  const entries = moduleEntries(readme);
  const overview = await parseFlowchart(overviewSource(readme));
  const overviewNodes = [...overview.subgraphs, ...overview.vertices];
  const modules: ModuleSpec[] = [];
  for (const entry of entries) {
    const node = overviewNodes.find((candidate) => findByLabel([entry], candidate.label));
    if (!node || !entry.dir || !existsSync(join(specRoot, entry.dir))) continue;
    const module = await moduleSpec(specRoot, entry, entry.dir);
    if (module) modules.push({ ...module, overviewId: node.id });
  }
  return { entries, overview, modules };
}

async function moduleSpec(
  specRoot: string,
  entry: ModuleEntry,
  dir: string,
): Promise<Omit<ModuleSpec, "overviewId"> | undefined> {
  const slug = dir.replace(/^\d+_/, "");
  if (dir === storageDir) return { entry, slug, ...(await storage(specRoot)) };
  const found = moduleDocuments(join(specRoot, dir)).flatMap((document) => {
    const markdown = read(join(specRoot, dir, document));
    const components = componentSection(markdown);
    return components ? [{ document, title: documentTitle(markdown) ?? document, components }] : [];
  });
  const [first, ...rest] = found;
  if (!first) return undefined;
  const flowchart = first.components.mermaid ? await parseFlowchart(first.components.mermaid) : undefined;
  const more: TitledFlowchart[] = [];
  for (const { document, title, components } of rest) {
    if (!components.mermaid) continue;
    const flowchart = await parseFlowchart(components.mermaid);
    more.push({ title, flowchart, parts: components.parts, document: `${dir}/${document}` });
  }
  return {
    entry,
    slug,
    sources: [first, ...rest].map(({ document }) => `${dir}/${document}`),
    parts: first.components.parts,
    ...(flowchart ? { flowchart } : {}),
    ...(more.length > 0 ? { moreFlowcharts: more } : {}),
  };
}

/**
 * The module's documents in the order its README lists them, then the other Markdown files of the directory by name.
 * The first one with a 構成要素 section is the module's diagram, and the diagrams of the others are drawn after it.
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

/**
 * The storage engine's parts and the diagrams of their relations (the first one as the module's diagram), then the
 * diagram of the 構成要素 section of each part's documents, each drawing the inside of its part. Throws, listing every
 * mismatch, when a diagram of the relations draws a vertex that is not a listed part or a listed part is in none.
 */
async function storage(
  specRoot: string,
): Promise<Pick<ModuleSpec, "sources" | "parts" | "flowchart" | "flowchartTitle" | "moreFlowcharts">> {
  const readme = read(join(specRoot, storageDir, "README.md"));
  const parts = storageParts(readme);
  const diagrams: TitledFlowchart[] = [];
  for (const { title, mermaid } of partRelationSources(readme)) {
    diagrams.push({ title, flowchart: await parseFlowchart(mermaid) });
  }
  const errors = partDiagramErrors(parts, diagrams);
  if (errors.length > 0) {
    throw new Error(`${storageDir}/README.md: the diagrams do not match the parts:\n${errors.join("\n")}`);
  }
  const [first, ...relations] = diagrams;
  const more = [...relations];
  for (const part of parts) {
    const dir = `${storageDir}/${part.dir}`;
    for (const document of moduleDocuments(join(specRoot, dir))) {
      const markdown = read(join(specRoot, dir, document));
      const components = componentSection(markdown);
      if (!components?.mermaid) continue;
      more.push({
        title: documentTitle(markdown) ?? document,
        flowchart: await parseFlowchart(components.mermaid),
        parts: components.parts,
        document: `${dir}/${document}`,
        part: part.name,
      });
    }
  }
  return {
    sources: [`${storageDir}/README.md`, ...parts.map((part) => `${storageDir}/${part.dir}/README.md`)],
    parts: parts.map((part) => {
      const partReadme = join(specRoot, storageDir, part.dir, "README.md");
      return { name: part.name, description: existsSync(partReadme) ? partDescription(read(partReadme)) : "" };
    }),
    ...(first ? { flowchart: first.flowchart, flowchartTitle: first.title } : {}),
    ...(more.length > 0 ? { moreFlowcharts: more } : {}),
  };
}
