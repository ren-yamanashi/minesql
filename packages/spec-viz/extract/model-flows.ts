import { readFileSync } from "node:fs";
import { join } from "node:path";
import { type CoverageSection, coverageSections } from "./coverage-sections.ts";
import { parseDrawnFlowchart } from "./flowchart.ts";
import { documentTitle } from "./markdown.ts";
import type { ModelDiagram } from "./models.ts";
import { partLine } from "./part-line.ts";
import type { FlowGroup } from "./process-flows.ts";
import { moduleDocuments, storageDir } from "./spec-data.ts";
import { parseSequenceDiagram } from "./sequence-diagram.ts";
import { parseStateDiagram } from "./state-diagram.ts";
import { stateMeanings } from "./states.ts";
import type { ModuleSpec } from "./types.ts";

/**
 * The module's flow groups with its mermaid models that are not class diagrams or trees added, each placed at the
 * heading of the first section it is drawn from (or at the part of that section its `at` names), as the diagrams of
 * the documents are placed at their lines. The meanings of a state diagram's states are read from its sections. Lists
 * why a model cannot be added: a section the module's documents do not have, words of `at` that name no one part, or
 * a diagram mermaid cannot read.
 */
export async function withModelFlows(
  groups: FlowGroup[],
  models: ModelDiagram[],
  specRoot: string,
  module: ModuleSpec,
): Promise<{ groups: FlowGroup[]; errors: string[] }> {
  const dir = module.entry.dir;
  const own = models.filter(
    (model) =>
      model.module === module.slug &&
      !["classDiagram", "links", "ranges", "joins", "tree", "scenario", "band"].includes(model.kind),
  );
  if (own.length === 0) return { groups, errors: [] };
  // The storage engine's flow groups are its parts', which a model is not placed in.
  if (!dir || dir === storageDir) return { groups, errors: own.map((model) => `models/${model.id}: not placed`) };
  const documents = documentLines(specRoot, dir);
  const errors: string[] = [];
  const found = groups.find((candidate) => candidate.part === undefined);
  const group: FlowGroup = found
    ? { ...found, flows: [...found.flows], sequences: [...found.sequences], states: [...found.states] }
    : emptyGroup();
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
    const [first] = sections;
    const line = model.at === undefined || !first ? first?.line : partLine(first, model.at);
    if (line === undefined) {
      errors.push(`models/${model.id}: no one item or paragraph of ${model.from[0] ?? ""} starts with ${model.at}`);
      continue;
    }
    const at = (first?.at ?? 0) - (first?.line ?? 0) + line;
    try {
      if (model.kind === "sequenceDiagram") {
        group.sequences.push({ id: model.id, at, diagram: await parseSequenceDiagram(model.source) });
      } else if (model.kind === "flowchart") {
        const { flowchart, edgeIds } = await parseDrawnFlowchart(model.source);
        const vertices = flowchart.vertices.map((vertex) => ({ id: vertex.id, label: vertex.label }));
        const arrows = flowchart.edges.map((edge, index) => ({ id: edgeIds[index] ?? "", ...edge }));
        group.flows.push({ id: model.id, at, source: model.source, vertices, arrows });
      } else {
        const diagram = await parseStateDiagram(model.source);
        const nodes = sections.flatMap((section) => section?.nodes ?? []);
        group.states.push({ id: model.id, at, diagram, meanings: stateMeanings(nodes, diagram.states), lists: [] });
      }
    } catch (error) {
      errors.push(`models/${model.id}: ${error instanceof Error ? error.message : String(error)}`);
    }
  }
  return { groups: found ? groups.map((candidate) => (candidate === found ? group : candidate)) : [group], errors };
}

/** A document of a module with its sections, after `offset` lines of the module's documents before it. */
export interface DocumentLines {
  document: string;
  /** The title (`#`) of the document. */
  title: string;
  offset: number;
  sections: CoverageSection[];
}

/** The module's documents in the order its flow groups read them, each with the lines of those before it. */
export function documentLines(specRoot: string, dir: string): DocumentLines[] {
  let offset = 0;
  return moduleDocuments(join(specRoot, dir)).map((file) => {
    const document = `${dir}/${file}`;
    const markdown = readFileSync(join(specRoot, document), "utf8");
    const title = documentTitle(markdown) ?? document;
    const read = { document, title, offset, sections: coverageSections(markdown, document).sections };
    offset += markdown.split("\n").length;
    return read;
  });
}

function emptyGroup(): FlowGroup {
  return { flows: [], unread: [], sequences: [], unreadSequences: [], states: [], unreadStates: [] };
}
