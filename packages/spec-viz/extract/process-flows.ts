import { readFileSync } from "node:fs";
import { join } from "node:path";
import type { FadedBox } from "./faded-boxes.ts";
import { parseDrawnFlowchart } from "./flowchart.ts";
import { inlineMarkdown, parseMarkdown } from "./markdown.ts";
import { headingSections, sectionAt } from "./section-lines.ts";
import { type ProcessSequence, documentSequences } from "./sequences.ts";
import { documentGroups } from "./document-groups.ts";
import { documentStates, type ProcessStateDiagram } from "./states.ts";
import type { ModuleSpec } from "./types.ts";

export interface FlowStep {
  id: string;
  /** The label as written, line breaks as `<br>`. */
  label: string;
}

export interface FlowArrow {
  /** The `data-id` of the arrow's path when mermaid draws the flowchart. */
  id: string;
  from: string;
  to: string;
  label?: string;
}

/** A flowchart of a section of a document. */
export interface ProcessFlow {
  /** `<document>#<heading>`: the heading right above the flowchart (its section's or a subsection's). */
  id: string;
  /** The heading right above the flowchart; undefined right under the 処理の流れ section's own heading. */
  heading?: string;
  /** The line the flowchart starts at: of its document, or in a group, of the group's documents read one by one. */
  at: number;
  /** The mermaid source, drawn as it is. */
  source: string;
  vertices: FlowStep[];
  arrows: FlowArrow[];
  /** The section of the heading right above the flowchart (see sectionAt), as a module's flows give it. */
  section?: string;
  /** The boxes and the frames of another module a flowchart of models/ draws faded (see faded-boxes.ts). */
  faded?: FadedBox[];
}

/** A flowchart that mermaid could not read, with why. */
export interface UnreadFlow {
  id: string;
  reason: string;
  /** The line the diagram starts at in its document. */
  at?: number;
  /** The section of the heading right above the diagram (see sectionAt), as a module's flows give it. */
  section?: string;
}

/**
 * The flowcharts, the sequence diagrams and the state diagrams of a module, or of a part of the storage engine
 * (`part`). `at` orders them as the documents write them.
 */
export interface FlowGroup {
  part?: string;
  flows: ProcessFlow[];
  unread: UnreadFlow[];
  sequences: ProcessSequence[];
  unreadSequences: UnreadFlow[];
  states: ProcessStateDiagram[];
  unreadStates: UnreadFlow[];
}

const sectionTitle = "処理の流れ";
/** The section whose flowchart draws the document's parts (see components.ts), not a flow. */
const componentsTitle = "構成要素";

/**
 * The flowcharts (not the other mermaid diagrams) of the `##` sections of a document but 構成要素, in the order
 * written.
 */
export async function documentFlows(
  markdown: string,
  document: string,
): Promise<{ flows: ProcessFlow[]; unread: UnreadFlow[] }> {
  const flows: ProcessFlow[] = [];
  const unread: UnreadFlow[] = [];
  const ids = new Set<string>();
  // The `##` section a node is in, and the heading right above it.
  let top: string | undefined;
  let title = "";
  for (const node of parseMarkdown(markdown).children) {
    if (node.type === "heading") {
      title = inlineMarkdown(node.children);
      if (node.depth <= 2) top = node.depth === 2 ? title : undefined;
    }
    if (top === undefined || top === componentsTitle) continue;
    if (node.type !== "code" || node.lang !== "mermaid" || !/^\s*(?:flowchart|graph)\b/.test(node.value)) continue;
    const base = `${document}#${title}`;
    let id = base;
    for (let count = 2; ids.has(id); count++) id = `${base} ${count}`;
    ids.add(id);
    try {
      const { flowchart, edgeIds } = await parseDrawnFlowchart(node.value);
      flows.push({
        id,
        ...(title === sectionTitle ? {} : { heading: title }),
        at: node.position?.start.line ?? 0,
        source: node.value,
        vertices: flowchart.vertices.map((vertex) => ({ id: vertex.id, label: vertex.label })),
        arrows: flowchart.edges.map((edge, index) => ({ id: edgeIds[index] ?? "", ...edge })),
      });
    } catch (error) {
      const reason = error instanceof Error ? error.message : String(error);
      unread.push({ id, reason, at: node.position?.start.line ?? 0 });
    }
  }
  return { flows, unread };
}

/**
 * The flowcharts (see documentFlows), the sequence diagrams and the state diagrams of the module's documents
 * and of the documents of `extra` (see documentGroups), grouped by the storage engine's parts for
 * the storage engine, each with the section it is in. Groups without any are left out.
 */
export async function moduleFlows(specRoot: string, module: ModuleSpec, extra: string[] = []): Promise<FlowGroup[]> {
  const groups: FlowGroup[] = [];
  for (const { part, documents } of documentGroups(specRoot, module, extra)) {
    const group: FlowGroup = {
      ...(part === undefined ? {} : { part }),
      flows: [],
      unread: [],
      sequences: [],
      unreadSequences: [],
      states: [],
      unreadStates: [],
    };
    let lines = 0;
    for (const document of documents) {
      const markdown = readFileSync(join(specRoot, document), "utf8");
      const headings = headingSections(markdown, document);
      const placed = <T extends { at?: number }>(drawing: T): T & { at: number; section: string } => ({
        ...drawing,
        at: lines + (drawing.at ?? 0),
        section: sectionAt(headings, document, drawing.at ?? 0),
      });
      const found = await documentFlows(markdown, document);
      const drawn = await documentSequences(markdown, document);
      group.flows.push(...found.flows.map(placed));
      group.unread.push(...found.unread.map(placed));
      group.sequences.push(...drawn.sequences.map(placed));
      group.unreadSequences.push(...drawn.unread.map(placed));
      const stated = await documentStates(markdown, document);
      group.states.push(...stated.states.map(placed));
      group.unreadStates.push(...stated.unread.map(placed));
      lines += markdown.split("\n").length;
    }
    const counts = [
      group.flows,
      group.unread,
      group.sequences,
      group.unreadSequences,
      group.states,
      group.unreadStates,
    ];
    if (counts.some((found) => found.length > 0)) groups.push(group);
  }
  return groups;
}
