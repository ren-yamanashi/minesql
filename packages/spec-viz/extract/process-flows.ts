import { readFileSync } from "node:fs";
import { join } from "node:path";
import type { Heading } from "mdast";
import { parseDrawnFlowchart } from "./flowchart.ts";
import { inlineMarkdown, parseMarkdown, section } from "./markdown.ts";
import { type ProcessSequence, documentSequences } from "./sequences.ts";
import { moduleDocuments, storageDir } from "./spec-data.ts";
import { documentStates, type ProcessStateDiagram } from "./states.ts";
import { storageParts } from "./storage.ts";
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

/** A flowchart of a document's 処理の流れ section. */
export interface ProcessFlow {
  /** `<document>#<heading>`: the subsection the flowchart is in, or 処理の流れ when it is above the subsections. */
  id: string;
  /** The subsection the flowchart is in; undefined above the subsections. */
  heading?: string;
  /** The line the flowchart starts at: of its document, or in a group, of the group's documents read one by one. */
  at: number;
  /** The mermaid source, drawn as it is. */
  source: string;
  vertices: FlowStep[];
  arrows: FlowArrow[];
}

/** A flowchart that mermaid could not read, with why. */
export interface UnreadFlow {
  id: string;
  reason: string;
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

/** The flowcharts (not the other mermaid diagrams) of the 処理の流れ section of a document, in the order written. */
export async function documentFlows(
  markdown: string,
  document: string,
): Promise<{ flows: ProcessFlow[]; unread: UnreadFlow[] }> {
  const flows: ProcessFlow[] = [];
  const unread: UnreadFlow[] = [];
  const ids = new Set<string>();
  let heading: Heading | undefined;
  for (const node of section(parseMarkdown(markdown), sectionTitle) ?? []) {
    if (node.type === "heading") heading = node;
    if (node.type !== "code" || node.lang !== "mermaid" || !/^\s*(?:flowchart|graph)\b/.test(node.value)) continue;
    const title = heading ? inlineMarkdown(heading.children) : undefined;
    const base = `${document}#${title ?? sectionTitle}`;
    let id = base;
    for (let count = 2; ids.has(id); count++) id = `${base} ${count}`;
    ids.add(id);
    try {
      const { flowchart, edgeIds } = await parseDrawnFlowchart(node.value);
      flows.push({
        id,
        ...(title === undefined ? {} : { heading: title }),
        at: node.position?.start.line ?? 0,
        source: node.value,
        vertices: flowchart.vertices.map((vertex) => ({ id: vertex.id, label: vertex.label })),
        arrows: flowchart.edges.map((edge, index) => ({ id: edgeIds[index] ?? "", ...edge })),
      });
    } catch (error) {
      unread.push({ id, reason: error instanceof Error ? error.message : String(error) });
    }
  }
  return { flows, unread };
}

/**
 * The flowcharts of the 処理の流れ sections, and the sequence diagrams and the state diagrams of the module's documents,
 * grouped by the storage engine's parts for the storage engine. Groups without any are left out.
 */
export async function moduleFlows(specRoot: string, module: ModuleSpec): Promise<FlowGroup[]> {
  const dir = module.entry.dir;
  if (!dir) return [];
  const dirs: { part?: string; dir: string }[] =
    dir === storageDir
      ? storageParts(readFileSync(join(specRoot, dir, "README.md"), "utf8")).map((part) => ({
          part: part.name,
          dir: `${dir}/${part.dir}`,
        }))
      : [{ dir }];
  const groups: FlowGroup[] = [];
  for (const { part, dir: partDir } of dirs) {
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
    for (const file of moduleDocuments(join(specRoot, partDir))) {
      const markdown = readFileSync(join(specRoot, partDir, file), "utf8");
      const found = await documentFlows(markdown, `${partDir}/${file}`);
      const drawn = await documentSequences(markdown, `${partDir}/${file}`);
      group.flows.push(...found.flows.map((flow) => ({ ...flow, at: lines + flow.at })));
      group.unread.push(...found.unread);
      group.sequences.push(...drawn.sequences.map((sequence) => ({ ...sequence, at: lines + sequence.at })));
      group.unreadSequences.push(...drawn.unread);
      const stated = await documentStates(markdown, `${partDir}/${file}`);
      group.states.push(...stated.states.map((state) => ({ ...state, at: lines + state.at })));
      group.unreadStates.push(...stated.unread);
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
