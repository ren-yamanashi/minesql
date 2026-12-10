import { coverageSections } from "./coverage-sections.ts";
import { inlineMarkdown, parseMarkdown } from "./markdown.ts";
import type { ModelDiagram } from "./models.ts";
import type { UnreadFlow } from "./process-flows.ts";
import { sectionParts } from "./section-parts.ts";
import { parseSequenceDiagram, type SequenceDiagram, type SequenceNode } from "./sequence-diagram.ts";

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

/**
 * The messages and the notes of a sequence diagram in the order written (those of every branch of a block in turn),
 * each as its text with the participants at its ends by their names: `<from> -> <to>: <text>` for a message, and
 * `Note over <participants>: <text>` for a note.
 */
export function sequenceSteps(diagram: SequenceDiagram): string[] {
  const name = (id: string) => diagram.participants.find((participant) => participant.id === id)?.name ?? id;
  const steps = (nodes: SequenceNode[]): string[] =>
    nodes.flatMap((node) => {
      if (node.kind === "block") return node.branches.flatMap((branch) => steps(branch.nodes));
      if (node.kind === "note") return [`Note over ${node.over.map(name).join(",")}: ${node.text}`];
      return [`${name(node.from)} -> ${name(node.to)}: ${node.text}`];
    });
  return steps(diagram.nodes);
}

/**
 * The steps of `replaced` (see sequenceSteps) that `by` does not have in the same order: each step is looked for after
 * the step of `by` the step before it matched.
 */
export function missingSteps(replaced: SequenceDiagram, by: SequenceDiagram): string[] {
  const found = sequenceSteps(by);
  let next = 0;
  return sequenceSteps(replaced).filter((step) => {
    const at = found.indexOf(step, next);
    if (at < 0) return true;
    next = at + 1;
    return false;
  });
}

/**
 * Why the sequence diagrams of models/ that replace a sequence diagram of the specification (`replaces`) cannot: the
 * id names no sequence diagram of a section of the model's `from`, mermaid cannot read the diagram, or the model's
 * diagram does not have a message or a note of it (see missingSteps). `read` gives the Markdown of a document of the
 * specification, undefined when there is none.
 */
export async function replacementErrors(
  models: ModelDiagram[],
  read: (document: string) => string | undefined,
): Promise<string[]> {
  const errors: string[] = [];
  for (const model of models) {
    const { replaces } = model;
    if (replaces === undefined) continue;
    const at = `models/${model.id} replaces ${replaces}`;
    const document = replaces.slice(0, replaces.indexOf("#"));
    const markdown = read(document);
    const sections = markdown === undefined ? [] : coverageSections(markdown, document).sections;
    const owned = sections
      .filter((section) => model.from.includes(section.id))
      .some((section) =>
        sectionParts(section).some(
          (part) => part.kind === "diagram" && part.diagram === "sequenceDiagram" && part.text === replaces,
        ),
      );
    if (markdown === undefined || !owned) {
      errors.push(`${at}: not a sequence diagram of a section of the model's from`);
      continue;
    }
    const found = await documentSequences(markdown, document);
    const replaced = found.sequences.find((sequence) => sequence.id === replaces);
    const by = await parseSequenceDiagram(model.source).catch(() => undefined);
    if (!replaced || !by) {
      errors.push(`${at}: mermaid cannot read the diagram`);
      continue;
    }
    errors.push(...missingSteps(replaced.diagram, by).map((step) => `${at}: the model has no ${step}`));
  }
  return errors;
}
