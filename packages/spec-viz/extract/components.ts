import { beforeSubsections, mermaidBlocks, parseMarkdown, section, topLevelItems } from "./markdown.ts";
import type { Part } from "./types.ts";

export interface ComponentSection {
  /** The top-level `name: description` items before the first subsection. */
  parts: Part[];
  /** The first mermaid block before the first subsection. */
  mermaid?: string;
}

/** What the section 「構成要素」 of a document lists and draws; undefined when it has no such section. */
export function componentSection(markdown: string): ComponentSection | undefined {
  const nodes = section(parseMarkdown(markdown), "構成要素");
  if (!nodes) return undefined;
  const body = beforeSubsections(nodes);
  const mermaid = mermaidBlocks(body)[0];
  return { parts: topLevelItems(body), ...(mermaid ? { mermaid } : {}) };
}
