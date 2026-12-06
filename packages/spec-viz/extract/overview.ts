import { findByLabel } from "./labels.ts";
import { mermaidBlocks, sectionLines, tableRows } from "./markdown.ts";
import { mermaidNodes } from "./mermaid-nodes.ts";
import type { Diagram } from "./types.ts";

/** A row of the module table of the specification's README. */
export interface ModuleEntry {
  name: string;
  /** The 役割 cell, split at its line breaks (`<br/>`). */
  description: string[];
  /** The directory the 仕様 cell names, by a link (`[002_connection/](…)`) or as code (`` `009_optimizer/` ``). */
  dir: string | undefined;
}

export function moduleEntries(readme: string): ModuleEntry[] {
  const lines = sectionLines(readme, "モジュール");
  if (!lines) throw new Error("README.md: no section 「モジュール」");
  return tableRows(lines).map(([name = "", role = "", spec = ""]) => ({
    name,
    description: role
      .split(/<br\s*\/?>/)
      .map((line) => line.trim())
      .filter(Boolean),
    dir: /\]\(\.\/([^/)]+)\//.exec(spec)?.[1] ?? /`([^/`]+)\/`/.exec(spec)?.[1],
  }));
}

export interface Overview {
  diagram: Diagram;
  /** The module each overview node or subgraph stands for, keyed by its mermaid id. */
  modulesByNode: Map<string, ModuleEntry>;
}

export function overview(readme: string, entries: ModuleEntry[]): Overview {
  const lines = sectionLines(readme, "全体像");
  const source = lines ? mermaidBlocks(lines)[0] : undefined;
  if (!source) throw new Error("README.md: no mermaid diagram in the section 「全体像」");
  const modulesByNode = new Map<string, ModuleEntry>();
  const nodes = mermaidNodes(source).map((node) => {
    const entry = findByLabel(entries, node.label);
    if (entry) modulesByNode.set(node.id, entry);
    return { ...node, description: entry?.description ?? [] };
  });
  return { diagram: { mermaid: source, nodes }, modulesByNode };
}
