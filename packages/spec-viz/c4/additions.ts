import type { Flowchart, SpecData } from "../extract/types.ts";
import type { AdditionTexts } from "./texts-yaml-diagrams.ts";

/**
 * The specification with the diagram of the parts of each module whose page's texts add to it (`additions`, keyed by
 * the page) drawing the added elements as boxes and the added relations as arrows after its own, as if the
 * specification's diagram drew them: the model makes them as it makes the diagram's own (see c4/module-view.ts). Throws,
 * listing every mismatch: texts of a page that is not a module's with a diagram of the parts, a section of `from` the
 * specification does not have (`hasSection`), an added element whose id is a box of the diagram, and a relation whose
 * end is neither a box of the diagram nor an added element.
 */
export function withAdditions(
  spec: SpecData,
  additions: Record<string, AdditionTexts>,
  hasSection: (id: string) => boolean,
): SpecData {
  const errors: string[] = [];
  for (const page of Object.keys(additions)) {
    const module = spec.modules.find((candidate) => candidate.slug === page);
    if (!module?.flowchart) errors.push(`${page} additions: the page is not a module's with a diagram of the parts`);
  }
  const modules = spec.modules.map((module) => {
    const added = additions[module.slug];
    if (!added || !module.flowchart) return module;
    const where = `${module.slug} additions`;
    const { flowchart, errors: found } = addedFlowchart(module.flowchart, added, hasSection, where);
    errors.push(...found);
    return { ...module, flowchart };
  });
  if (errors.length > 0) throw new Error(`the texts do not match the specification:\n${errors.join("\n")}`);
  return { ...spec, modules };
}

/** The flowchart with the added boxes and arrows, and the mismatches (see withAdditions). */
export function addedFlowchart(
  flowchart: Flowchart,
  added: AdditionTexts,
  hasSection: (id: string) => boolean,
  where: string,
): { flowchart: Flowchart; errors: string[] } {
  const boxes = new Set([...flowchart.vertices, ...flowchart.subgraphs].map((vertex) => vertex.id));
  const ids = Object.keys(added.elements);
  const sections = [
    ...Object.entries(added.elements).map(([id, element]) => [`elements ${id}`, element.from] as const),
    ...added.relations.map((relation, index) => [`relations ${index}`, relation.from] as const),
  ];
  const errors = [
    ...ids.filter((id) => boxes.has(id)).map((id) => `${where} elements ${id}: the diagram has a box ${id}`),
    ...sections
      .filter(([, from]) => !hasSection(from))
      .map(([at, from]) => `${where} ${at}: ${from} is not a section of the specification`),
    ...added.relations.flatMap(({ source, target }, index) =>
      [source, target]
        .filter((end) => !boxes.has(end) && !ids.includes(end))
        .map((end) => `${where} relations ${index}: ${end} is neither a box of the diagram nor an added element`),
    ),
  ];
  return {
    flowchart: {
      ...flowchart,
      vertices: [
        ...flowchart.vertices,
        ...Object.entries(added.elements).map(([id, { name }]) => ({ id, label: name, shape: "box" as const })),
      ],
      edges: [
        ...flowchart.edges,
        ...added.relations.map(({ source, target, label }) => ({ from: source, to: target, label })),
      ],
    },
    errors,
  };
}
