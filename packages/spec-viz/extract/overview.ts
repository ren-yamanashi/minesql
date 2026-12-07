import type { TableCell } from "mdast";
import { inlineMarkdown, mermaidBlocks, parseMarkdown, section, tableRows } from "./markdown.ts";
import type { ModuleEntry } from "./types.ts";

const moduleSection = "モジュール";

/** The id of the module table, as a section's first table is named (see site/choices.ts sectionTables). */
export const moduleTableId = `README.md#${moduleSection}`;

/** The rows of the module table (section 「モジュール」) of the specification's README. */
export function moduleEntries(readme: string): ModuleEntry[] {
  const nodes = section(parseMarkdown(readme), moduleSection);
  if (!nodes) throw new Error("README.md: no section 「モジュール」");
  return tableRows(nodes).map(([name, role, spec]) => ({
    name: name ? inlineMarkdown(name.children).trim() : "",
    description: role ? inlineMarkdown(role.children).trim() : "",
    dir: spec && specDir(spec),
  }));
}

function specDir(cell: TableCell): string | undefined {
  for (const node of cell.children) {
    const path = node.type === "link" ? node.url : node.type === "inlineCode" ? node.value : undefined;
    const dir = path && /^(?:\.\/)?([^/]+)\//.exec(path)?.[1];
    if (dir) return dir;
  }
  return undefined;
}

/** The mermaid source of the overview (section 「全体像」) of the specification's README. */
export function overviewSource(readme: string): string {
  const nodes = section(parseMarkdown(readme), "全体像");
  const source = nodes && mermaidBlocks(nodes)[0];
  if (!source) throw new Error("README.md: no mermaid diagram in the section 「全体像」");
  return source;
}
