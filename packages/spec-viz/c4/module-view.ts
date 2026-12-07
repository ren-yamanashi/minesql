import { displayLabel, findByLabel } from "../extract/labels.ts";
import type { Flowchart, ModuleSpec, Part } from "../extract/types.ts";
import { colorName } from "./colors.ts";
import { relations } from "./edges.ts";
import { type ElementRegistry, parentOf } from "./elements.ts";
import type { C4Element, C4Relation, C4View, ViewInclude } from "./types.ts";

export interface ModuleContext {
  /** The modules the overview shows. */
  modules: ModuleSpec[];
  /** The element of each module, keyed by its slug. */
  moduleFqns: Map<string, string>;
  registry: ElementRegistry;
}

export const viewTag = (slug: string) => `v_${slug}`;

/** The view of the module's diagram drawn below its first one (`index` counts the diagrams after the first). */
export const moreViewId = (slug: string, index: number) => `${slug}_${index + 2}`;

/** Whether the part says it belongs to the module (`テーブル参照 (SQL パーサーの構成要素)`). */
function belongsTo(part: Part, module: ModuleSpec): boolean {
  const notes = ["(", "（"].map((paren) => `${paren}${module.entry.name}の構成要素`);
  return notes.some((note) => part.name.includes(note) || part.description.includes(note));
}

/**
 * The Component diagram of a module, scoped to the module's element (drawn as its boundary). A vertex or subgraph of
 * the module's flowchart becomes:
 * - the element of the module it is named after (a vertex named after this module: a part of it, since LikeC4 has
 *   no relation between an element and its own parts)
 * - inside a subgraph: a part of the subgraph's element
 * - a listed part (the 構成要素 list) that notes another module (`(SQL パーサーの構成要素)`): a part of that module
 * - another listed part: a part of this module, unless the flowchart draws the module's boundary as a subgraph
 * - another subgraph: a grouping of this module; another vertex: an external element (whose part it is is not said)
 *
 * In a further diagram, a vertex named after a part the module's first diagram draws is that part, and the listed
 * parts are those of the further diagram's own document.
 *
 * The module's further diagrams (`moreFlowcharts`) become unscoped views of their own (`moreViews`), shown on the
 * module's page with its texts. A further diagram of the inside of a part (`part`) is scoped to that part instead, and
 * its subgraph named after the part or the module is the part.
 */
export function buildModuleView(
  module: ModuleSpec,
  context: ModuleContext,
): { relations: C4Relation[]; view: C4View; moreViews: C4View[] } {
  const { modules, moduleFqns, registry } = context;
  const own = moduleFqns.get(module.slug);
  if (!own) throw new Error(`${module.slug}: the overview has no element for the module`);
  const slugByFqn = new Map([...moduleFqns].map(([slug, fqn]) => [fqn, slug]));
  const moduleOf = (label: string) =>
    findByLabel(
      modules.map((candidate) => ({ name: candidate.entry.name, module: candidate })),
      label,
    )?.module;
  const ownerSlug = (fqn: string): string | undefined => {
    for (let at: string | undefined = fqn; at; at = parentOf(at)) {
      const slug = slugByFqn.get(at);
      if (slug) return slug;
    }
    return undefined;
  };
  // Each diagram of the module starts its own view with the module's element.
  let include = new Map<string, ViewInclude>([[own, { fqn: own }]]);
  const show = (element: C4Element, overrides: Omit<ViewInclude, "fqn"> = {}) => {
    for (let at = parentOf(element.fqn); at && !slugByFqn.has(element.fqn); at = parentOf(at)) {
      if (!include.has(at)) include.set(at, { fqn: at });
      if (slugByFqn.has(at)) break;
    }
    include.set(element.fqn, { fqn: element.fqn, ...overrides });
    return element.fqn;
  };
  const part = (parent: string, id: string, label: string, described?: Part) => {
    const owner = ownerSlug(parent);
    const element = registry.ensure(parent, id, {
      kind: "component",
      title: displayLabel(label),
      ...(described?.description ? { description: described.description } : {}),
      ...(owner ? { color: colorName(owner) } : {}),
    });
    return show(element, {
      title: displayLabel(label),
      ...(described?.description ? { description: described.description } : {}),
    });
  };
  const moduleElement = (target: ModuleSpec) => {
    const fqn = moduleFqns.get(target.slug);
    const element = fqn && registry.get(fqn);
    if (!element) throw new Error(`${module.slug}: the overview has no element for ${target.slug}`);
    return show(element);
  };
  const external = (id: string, label: string) => {
    const init = { kind: "external" as const, title: displayLabel(label) };
    const found = registry.ensure(undefined, `ext_${id}`, init);
    // LikeC4 has no relation between an element and one inside it: a vertex whose name without its note names an
    // element that holds the module (`サーバー (DDL の SQL コマンド)`) is an element of its own.
    return own.startsWith(`${found.fqn}.`) ? registry.ensure(undefined, `ext_${id}`, init, init.title) : found;
  };

  const flowchart = module.flowchart;
  if (!flowchart) {
    module.parts.forEach((listed, index) => part(own, `p${index + 1}`, listed.name, listed));
    return { relations: [], view: scoped(module, own, include), moreViews: [] };
  }

  // Draws the flowchart's elements into `include` and returns its relations, numbered after the page's `earlier` ones.
  // `listedParts` are the parts its document lists, `drawnBefore` the parts the module's first diagram draws, and
  // `inner` the part whose inside the flowchart draws.
  const draw = (
    drawn: Flowchart,
    tag: string,
    earlier: C4Relation[],
    listedParts: Part[] = module.parts,
    drawnBefore: { name: string; fqn: string }[] = [],
    inner?: { name: string; fqn: string },
  ): C4Relation[] => {
    const subgraphs = new Map(drawn.subgraphs.map((subgraph) => [subgraph.id, subgraph]));
    const vertices = new Map(drawn.vertices.map((vertex) => [vertex.id, vertex]));
    const ownBoundary = drawn.subgraphs.some((subgraph) => moduleOf(subgraph.label)?.slug === module.slug);
    const fqns = new Map<string, string>();
    const vertexModules = drawn.vertices.flatMap((vertex) => moduleFqns.get(moduleOf(vertex.label)?.slug ?? "") ?? []);
    // LikeC4 draws a module around the modules inside it and leaves out the module's own relations to an element one
    // of those also has relations to: a vertex of such a module is drawn as an element of its own.
    const holdsDrawn = (target: ModuleSpec) =>
      vertexModules.some((fqn) => fqn.startsWith(`${moduleFqns.get(target.slug) ?? ""}.`));

    // `inside`: the element whose part a vertex or subgraph is, when it is drawn inside a subgraph.
    const place = (id: string, inside: string | undefined) => {
      const subgraph = subgraphs.get(id);
      const vertex = vertices.get(id);
      if (vertex?.shape === "diamond") return;
      const label = subgraph?.label ?? vertex?.label;
      if (label === undefined) throw new Error(`${module.slug}: unknown vertex ${id}`);
      const target = moduleOf(label);
      const listed = findByLabel(listedParts, label);
      const before = subgraph || inside ? undefined : findByLabel(drawnBefore, label);
      let fqn: string;
      const boundary = inner && registry.get(inner.fqn);
      // The diagram of a part draws its boundary as a subgraph named after the part, or after the module.
      if (subgraph && boundary && (findByLabel([inner], label) || target?.slug === module.slug)) {
        fqn = show(boundary);
      } else if (target && target.slug !== module.slug && !subgraph && holdsDrawn(target)) {
        fqn = show(external(id, label));
      } else if (target && (target.slug !== module.slug || subgraph)) fqn = moduleElement(target);
      else if (before) {
        const element = registry.get(before.fqn);
        if (!element) throw new Error(`${module.slug}: no element for ${before.fqn}`);
        fqn = show(element, {
          title: displayLabel(label),
          ...(listed?.description ? { description: listed.description } : {}),
        });
      } else if (target) fqn = part(own, id, label, { name: label, description: module.entry.description });
      else if (inside) fqn = part(inside, id, label, listed);
      else if (subgraph) {
        if (ownBoundary) throw new Error(`${module.slug}: subgraph ${id} is outside the module's boundary`);
        const kind = listed ? "component" : "grouping";
        const element = registry.ensure(own, id, {
          kind,
          title: displayLabel(label),
          ...(listed ? { description: listed.description, color: colorName(module.slug) } : {}),
        });
        fqn = show(element, listed?.description ? { description: listed.description } : {});
      } else {
        const owner =
          listed && modules.find((candidate) => candidate.slug !== module.slug && belongsTo(listed, candidate));
        if (owner) fqn = part(moduleElement(owner), id, label, listed);
        else if (listed && !ownBoundary) fqn = part(own, id, label, listed);
        else fqn = show(external(id, label));
      }
      fqns.set(id, fqn);
      for (const member of subgraph?.members ?? []) place(member, fqn);
    };
    const nestedIds = new Set(drawn.subgraphs.flatMap((subgraph) => subgraph.members));
    for (const id of [...subgraphs.keys(), ...vertices.keys()]) {
      if (!nestedIds.has(id) && !fqns.has(id)) place(id, undefined);
    }

    const fqnOf = (id: string) => {
      const fqn = fqns.get(id);
      if (!fqn) throw new Error(`${module.slug}: no element for ${id}`);
      return fqn;
    };
    return relations(drawn, fqnOf, tag, earlier);
  };

  const drawnRelations = draw(flowchart, viewTag(module.slug), []);
  const view = scoped(module, own, include);
  const firstParts = [...include.keys()].flatMap((fqn) => {
    const element = fqn === own || slugByFqn.has(fqn) ? undefined : registry.get(fqn);
    return element ? [{ name: element.title, fqn }] : [];
  });
  const moreViews = (module.moreFlowcharts ?? []).map((more, index) => {
    include = new Map([[own, { fqn: own }]]);
    const id = moreViewId(module.slug, index);
    const drawnParts = registry.elements
      .filter((element) => parentOf(element.fqn) === own)
      .map((element) => ({ name: element.title, fqn: element.fqn }));
    const inner = more.part === undefined ? undefined : findByLabel(drawnParts, more.part);
    if (more.part !== undefined && !inner) {
      throw new Error(`${module.slug}: the part ${more.part} is in no diagram of the module before it`);
    }
    drawnRelations.push(...draw(more.flowchart, viewTag(id), drawnRelations, more.parts, firstParts, inner));
    // Unscoped, unless it draws the inside of a part: the overview's element of the module opens the view scoped to
    // it, the module's first diagram, and the element of the part the view of its inside.
    const moreView: C4View = {
      id,
      ...(inner ? { of: inner.fqn } : {}),
      page: module.slug,
      title: more.title,
      direction: more.flowchart.direction,
      tag: viewTag(id),
      include: [...include.values()],
    };
    return moreView;
  });
  return { relations: drawnRelations, view, moreViews };
}

function scoped(module: ModuleSpec, own: string, include: Map<string, ViewInclude>): C4View {
  return {
    id: module.slug,
    of: own,
    title: module.flowchartTitle ?? module.entry.name,
    direction: module.flowchart?.direction ?? "TB",
    tag: viewTag(module.slug),
    include: [...include.values()],
  };
}
