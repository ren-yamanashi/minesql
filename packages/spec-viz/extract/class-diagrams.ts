import { loadMermaid } from "./flowchart.ts";
import { inlineMarkdown, parseMarkdown } from "./markdown.ts";
import type { UnreadFlow } from "./process-flows.ts";

/** A mermaid classDiagram of a document, drawn as it is. */
export interface ClassDiagramSource {
  /** `<document>#<heading>`: the heading the diagram is under. */
  id: string;
  heading?: string;
  source: string;
}

const isClassDiagram = (source: string) => /^\s*classDiagram\b/.test(source);

/** The classDiagrams of every section of a document, in the order written, and the ones mermaid cannot read. */
export async function documentClassDiagrams(
  markdown: string,
  document: string,
): Promise<{ diagrams: ClassDiagramSource[]; unread: UnreadFlow[] }> {
  const diagrams: ClassDiagramSource[] = [];
  const unread: UnreadFlow[] = [];
  const ids = new Set<string>();
  let heading: string | undefined;
  for (const node of parseMarkdown(markdown).children) {
    if (node.type === "heading") heading = inlineMarkdown(node.children);
    if (node.type !== "code" || node.lang !== "mermaid" || !isClassDiagram(node.value)) continue;
    const base = `${document}#${heading ?? ""}`;
    let id = base;
    for (let count = 2; ids.has(id); count++) id = `${base} ${count}`;
    ids.add(id);
    try {
      await assertClassDiagram(node.value);
      diagrams.push({ id, ...(heading === undefined ? {} : { heading }), source: node.value });
    } catch (error) {
      unread.push({ id, reason: error instanceof Error ? error.message : String(error) });
    }
  }
  return { diagrams, unread };
}

/**
 * The number of ```mermaid blocks that are classDiagrams, counted from the lines of the Markdown alone: what the site
 * draws is checked against it, so it does not share the reading of `documentClassDiagrams`.
 */
export function classDiagramCount(markdown: string): number {
  const lines = markdown.split("\n");
  return lines.filter((line, index) => {
    if (!/^\s*```\s*mermaid\s*$/.test(line)) return false;
    const first = lines.slice(index + 1).find((next) => next.trim() !== "");
    return first !== undefined && isClassDiagram(first);
  }).length;
}

async function assertClassDiagram(source: string): Promise<void> {
  const mermaid = await loadMermaid();
  await mermaid.parse(source);
  const diagram = await mermaid.mermaidAPI.getDiagramFromText(source);
  if (diagram.type !== "classDiagram") throw new Error(`not a classDiagram: ${diagram.type}`);
}
