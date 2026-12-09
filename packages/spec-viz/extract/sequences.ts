import { inlineMarkdown, parseMarkdown } from "./markdown.ts";
import type { UnreadFlow } from "./process-flows.ts";
import { parseSequenceDiagram, type SequenceDiagram } from "./sequence-diagram.ts";

/** A sequence diagram of a document, drawn in the page's 処理の流れ wherever the document writes it. */
export interface ProcessSequence {
  /** `<document>#<heading>`: the heading the diagram is under. */
  id: string;
  /** The heading the diagram is under; undefined right under the 処理の流れ section's own heading. */
  heading?: string;
  /** The line the diagram starts at: of its document, or in a group, of the group's documents read one by one. */
  at: number;
  diagram: SequenceDiagram;
  /** The section of the heading right above the diagram, as a module's flows give it (see moduleFlows). */
  section?: string;
}

const sectionTitle = "処理の流れ";

/** The sequence diagrams of every section of a document, in the order written. */
export async function documentSequences(
  markdown: string,
  document: string,
): Promise<{ sequences: ProcessSequence[]; unread: UnreadFlow[] }> {
  const sequences: ProcessSequence[] = [];
  const unread: UnreadFlow[] = [];
  const ids = new Set<string>();
  let title: string | undefined;
  for (const node of parseMarkdown(markdown).children) {
    if (node.type === "heading") title = inlineMarkdown(node.children);
    if (node.type !== "code" || node.lang !== "mermaid" || !/^\s*sequenceDiagram\b/.test(node.value)) continue;
    const base = `${document}#${title ?? ""}`;
    let id = base;
    for (let count = 2; ids.has(id); count++) id = `${base} ${count}`;
    ids.add(id);
    try {
      sequences.push({
        id,
        ...(title === undefined || title === sectionTitle ? {} : { heading: title }),
        at: node.position?.start.line ?? 0,
        diagram: await parseSequenceDiagram(node.value),
      });
    } catch (error) {
      const reason = error instanceof Error ? error.message : String(error);
      unread.push({ id, reason, at: node.position?.start.line ?? 0 });
    }
  }
  return { sequences, unread };
}
