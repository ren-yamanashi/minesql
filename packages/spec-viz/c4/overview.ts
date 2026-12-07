import { displayLabel } from "../extract/labels.ts";
import type { Flowchart, ModuleSpec } from "../extract/types.ts";
import { colorName } from "./colors.ts";
import { relations } from "./edges.ts";
import type { ElementRegistry } from "./elements.ts";
import { backwardRelations } from "./backward.ts";
import { mergeRoundTrips } from "./round-trips.ts";
import type { C4Relation, C4View } from "./types.ts";

export const overviewTag = "overview";
export const overviewViewId = "index";

export interface OverviewResult {
  /** The element of each module, keyed by its slug. */
  moduleFqns: Map<string, string>;
  relations: C4Relation[];
  view: C4View;
}

/**
 * The Container diagram from the README's overview: the vertices and subgraphs that stand for a module are containers,
 * another subgraph is the software system, another vertex outside every subgraph is a person (the client). A round
 * trip between two elements is one relation (see mergeRoundTrips), and a relation back toward the client along a
 * cycle is laid out backward (see backwardRelations).
 */
export function buildOverview(overview: Flowchart, modules: ModuleSpec[], registry: ElementRegistry): OverviewResult {
  const moduleById = new Map(modules.map((module) => [module.overviewId, module]));
  const subgraphs = new Map(overview.subgraphs.map((subgraph) => [subgraph.id, subgraph]));
  const vertices = new Map(overview.vertices.map((vertex) => [vertex.id, vertex]));
  const inside = new Set(overview.subgraphs.flatMap((subgraph) => subgraph.members));
  const fqns = new Map<string, string>();
  const moduleFqns = new Map<string, string>();
  const actors: string[] = [];

  const place = (id: string, parent: string | undefined) => {
    const subgraph = subgraphs.get(id);
    const vertex = vertices.get(id);
    if (vertex?.shape === "diamond") return;
    const label = subgraph?.label ?? vertex?.label;
    if (label === undefined) throw new Error(`overview: unknown vertex ${id}`);
    const module = moduleById.get(id);
    const element = registry.ensure(parent, id, {
      kind: module ? "container" : subgraph ? "system" : parent ? "container" : "actor",
      title: displayLabel(label),
      ...(module ? { description: module.entry.description, color: colorName(module.slug) } : {}),
      ...(vertex?.shape === "cylinder" ? { shape: "cylinder" as const } : {}),
    });
    fqns.set(id, element.fqn);
    if (element.kind === "actor") actors.push(element.fqn);
    if (module) moduleFqns.set(module.slug, element.fqn);
    for (const member of subgraph?.members ?? []) place(member, element.fqn);
  };
  for (const id of [...subgraphs.keys(), ...vertices.keys()]) {
    if (!inside.has(id) && !fqns.has(id)) place(id, undefined);
  }

  const fqnOf = (id: string) => {
    const fqn = fqns.get(id);
    if (!fqn) throw new Error(`overview: no element for ${id}`);
    return fqn;
  };
  const drawn = relations(overview, fqnOf, overviewTag);
  const backward = backwardRelations(drawn, actors);
  return {
    moduleFqns,
    relations: mergeRoundTrips(drawn, actors).map((relation) =>
      backward.has(relation.id) ? { ...relation, laidOutBackward: true as const } : relation,
    ),
    view: {
      id: overviewViewId,
      title: "Overview",
      direction: overview.direction,
      tag: overviewTag,
      include: [...fqns.values()].map((fqn) => ({ fqn })),
    },
  };
}
