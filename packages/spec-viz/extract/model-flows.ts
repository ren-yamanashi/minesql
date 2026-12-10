import { readFileSync } from "node:fs";
import { join } from "node:path";
import { type CoverageSection, coverageSections } from "./coverage-sections.ts";
import { fadedBoxes, type FlowOwner } from "./faded-boxes.ts";
import { parseDrawnFlowchart } from "./flowchart.ts";
import { itemText } from "./markdown.ts";
import type { ModelDiagram } from "./models.ts";
import type { FlowGroup } from "./process-flows.ts";
import { partStarting } from "./part-lines.ts";
import { type DocumentGroup, documentGroups } from "./document-groups.ts";
import { parseSequenceDiagram } from "./sequence-diagram.ts";
import { parseStateDiagram } from "./state-diagram.ts";
import { ownStateItem, stateMeanings } from "./states.ts";
import type { ModuleSpec } from "./types.ts";

/**
 * The module's flow groups with the models that are sequence diagrams, flowcharts (not trees) and state diagrams
 * added (`models`, those of any module the page draws), each placed in the group
 * of the document of the first section it is drawn from (see documentGroups; `extra` as there), at that section's
 * heading (or at its part the model's `at` names), as the diagrams of the documents are placed at their lines. The
 * meanings of a state diagram's states are read from its sections (from the list of its states alone when they have
 * one, see ownStateItem), and its states are named by the model where the sections name none. A flowchart draws faded
 * the boxes and the frames its `outside` names, as the page `owner` says (see faded-boxes.ts; by default the page of
 * `module`, of no part). Lists why a model cannot be added: a section the
 * module's documents do not have, words of `at` that name no one part, a diagram mermaid cannot read, or a box of
 * `outside` that cannot be drawn faded.
 */
export async function withModelFlows(
  groups: FlowGroup[],
  models: ModelDiagram[],
  specRoot: string,
  module: ModuleSpec,
  extra: string[] = [],
  owner: FlowOwner = { module: module.slug, parts: [] },
): Promise<{ groups: FlowGroup[]; errors: string[] }> {
  const own = models.filter((model) => ["sequenceDiagram", "flowchart", "stateDiagram"].includes(model.kind));
  if (own.length === 0) return { groups, errors: [] };
  const listed = documentGroups(specRoot, module, extra);
  const documents = documentLines(specRoot, listed);
  const errors: string[] = [];
  const filled = listed.map(({ part }): FlowGroup => {
    const found = groups.find((candidate) => candidate.part === part);
    return found
      ? { ...found, flows: [...found.flows], sequences: [...found.sequences], states: [...found.states] }
      : { ...emptyGroup(), ...(part === undefined ? {} : { part }) };
  });
  for (const model of own) {
    const sections = model.from.map((id) => {
      const document = documents.find((candidate) => id.startsWith(`${candidate.document}#`));
      const section = document?.sections.find((candidate) => candidate.id === id);
      return section && document ? { ...section, at: document.offset + section.line } : undefined;
    });
    const missing = model.from.filter((_, index) => sections[index] === undefined);
    if (missing.length > 0) {
      errors.push(...missing.map((id) => `models/${model.id}: ${id} is not a section of the module's documents`));
      continue;
    }
    const placed = modelLine(model, sections[0], documents);
    if (typeof placed === "string") {
      errors.push(placed);
      continue;
    }
    const at = placed;
    const part = documents.find((document) => document.document === sections[0]?.document)?.part;
    const group = filled.find((candidate) => candidate.part === part) ?? emptyGroup();
    try {
      if (model.kind === "sequenceDiagram") {
        group.sequences.push({ id: model.id, at, diagram: await parseSequenceDiagram(model.source) });
      } else if (model.kind === "flowchart") {
        const { flowchart, edgeIds } = await parseDrawnFlowchart(model.source);
        const vertices = flowchart.vertices.map((vertex) => ({ id: vertex.id, label: vertex.label }));
        const arrows = flowchart.edges.map((edge, index) => ({ id: edgeIds[index] ?? "", ...edge }));
        const faded = model.outside ? fadedBoxes(flowchart, model.outside, owner) : undefined;
        errors.push(...(faded?.errors ?? []).map((error) => `models/${model.id} outside: ${error}`));
        const drawn = { id: model.id, at, source: model.source, vertices, arrows };
        group.flows.push(faded?.boxes.length ? { ...drawn, faded: faded.boxes } : drawn);
      } else {
        const diagram = await parseStateDiagram(model.source);
        const nodes = sections.flatMap((section) => section?.nodes ?? []);
        // The list of the diagram's own states says what they are, not an item about another thing's states.
        const read = stateMeanings(ownStateItem(nodes, diagram.states)?.children ?? nodes, diagram.states);
        const names = Object.entries(model.states ?? {});
        errors.push(
          ...names
            .filter(([state]) => !diagram.states.includes(state))
            .map(([state]) => `models/${model.id}: ${state} is not a state of the diagram`),
        );
        const named = names
          .filter(([state]) => !read.some((meaning) => meaning.state === state))
          .map(([state, name]) => ({ state, name, description: "", details: [] }));
        const meanings = [...read, ...named];
        group.states.push({ id: model.id, at, diagram, meanings, lists: [] });
      }
    } catch (error) {
      errors.push(`models/${model.id}: ${error instanceof Error ? error.message : String(error)}`);
    }
  }
  const drawn = (group: FlowGroup) =>
    [group.flows, group.unread, group.sequences, group.unreadSequences, group.states, group.unreadStates].some(
      (found) => found.length > 0,
    );
  return { groups: filled.filter(drawn), errors };
}

/**
 * The lists of the sections of `documents` that a state diagram of models/ (among `models`) draws as its states (see
 * ownStateItem), each as `<section>\n<the list's title>`. A diagram mermaid cannot read draws none.
 */
export async function modelStateLists(models: ModelDiagram[], documents: DocumentLines[]): Promise<Set<string>> {
  const sections = documents.flatMap((document) => document.sections);
  const found = await Promise.all(
    models
      .filter((model) => model.kind === "stateDiagram")
      .map(async (model) => {
        const states = await parseStateDiagram(model.source).then(
          (diagram) => diagram.states,
          () => [],
        );
        return model.from.flatMap((id) => {
          const section = sections.find((candidate) => candidate.id === id);
          const item = section && ownStateItem(section.nodes, states);
          return item ? [`${id}\n${itemText(item)}`] : [];
        });
      }),
  );
  return new Set(found.flat());
}

/**
 * The line a model is placed at among the module's documents (see withModelFlows), or why it cannot be placed: its
 * first section's heading, or the part of that section the model's `at` names.
 */
export function modelLine(
  model: Pick<ModelDiagram, "id" | "at">,
  section: (CoverageSection & { at: number }) | undefined,
  documents: DocumentLines[],
): number | string {
  if (!section) return `models/${model.id}: drawn from no section`;
  if (model.at === undefined) return section.at;
  const part = partStarting(section, model.at);
  if (!part) return `models/${model.id}: no one item or paragraph of ${section.id} starts with ${model.at}`;
  const offset = documents.find((document) => document.document === section.document)?.offset ?? 0;
  return offset + part.line;
}

/**
 * A document of a module with its sections, after `offset` lines of the documents before it in its flow group (`part`:
 * the storage engine's part, none for another module).
 */
export interface DocumentLines {
  document: string;
  offset: number;
  sections: CoverageSection[];
  part?: string;
}

/** The documents of the module's flow groups (see documentGroups) in order, each with the lines of those before it. */
export function documentLines(specRoot: string, groups: DocumentGroup[]): DocumentLines[] {
  return groups.flatMap(({ part, documents }) => {
    let offset = 0;
    return documents.map((document) => {
      const markdown = readFileSync(join(specRoot, document), "utf8");
      const sections = coverageSections(markdown, document).sections;
      const read = { document, offset, sections, ...(part === undefined ? {} : { part }) };
      offset += markdown.split("\n").length;
      return read;
    });
  });
}

function emptyGroup(): FlowGroup {
  return { flows: [], unread: [], sequences: [], unreadSequences: [], states: [], unreadStates: [] };
}
