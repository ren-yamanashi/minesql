import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { overviewTag } from "../c4/overview.ts";
import type { C4Model } from "../c4/types.ts";
import type { SpecSections } from "../extract/coverage-sections.ts";
import type { ModelDiagram } from "../extract/models.ts";
import { relationSpec } from "../extract/relation-spec.ts";
import { moduleDocuments } from "../extract/spec-data.ts";
import type { ModuleEntry, ModuleSpec, SpecData } from "../extract/types.ts";
import type { ChildPage } from "../site/children.ts";
import { childPageLinks, childSitePages, pageTexts, type SitePage } from "../site/pages.ts";
import { withRelationMap } from "../site/relation-map.ts";
import { type RelationPageScope, splitRelation } from "../site/relation-split.ts";
import { parseRelationTexts, type RelationTexts } from "../site/relation-texts.ts";
import { colorRelations, relationColor, relationEntry, relationPage } from "../site/relations.ts";
import type { DrawingTaker } from "./child-drawings.ts";
import { pageScopes } from "./page-scopes.ts";
import { textsDir } from "./texts-files.ts";

/** The texts of the relations' pages: `<slug>.yaml` for the relation whose specification is `<number>_<slug>`. */
export const relationTextsDir = join(textsDir, "relations");

/** The slugs of the relations that have texts, each the page `/<slug>`, in the order of their files' names. */
export function relationSlugs(): string[] {
  const files = existsSync(relationTextsDir)
    ? readdirSync(relationTextsDir).filter((file) => file.endsWith(".yaml"))
    : [];
  return files.sort().map((file) => file.slice(0, -".yaml".length));
}

/**
 * Each relation that has texts, read as a module of its directory without a diagram of its parts, so that its pages
 * take child pages, models and coverage as a module's pages do. It stands for no element of the overview (an empty
 * `overviewId`), and is not drawn as a module. A relation without a row of the module table is left out here and
 * fails the build in withRelations.
 */
export function relationModules(specRoot: string, entries: ModuleEntry[]): ModuleSpec[] {
  return relationSlugs().flatMap((slug) => {
    const entry = relationEntry(slug, entries);
    const dir = entry?.dir;
    if (!entry || !dir) return [];
    const sources = moduleDocuments(join(specRoot, dir)).map((file) => `${dir}/${file}`);
    return [{ entry, slug, overviewId: "", sources, parts: [] }];
  });
}

/**
 * The pages of the relations that have texts, each with the drawings of its models of models/ (`models`) and followed
 * by its child pages (`children`, see childPages), each page with the parts of the relation's texts of the sections it
 * shows and the classDiagrams of the specification it takes (`takers`, see splitRelation); the ids of the drawings,
 * tables and models those parts draw (`held`), which the pages draw no other way; the slug of the relation of each
 * classDiagram of the specification its texts title (`classes`, keyed by the diagram's id); and the model with the
 * overview's lines of those relations drawn in the relations' color and with the map of each relation (see
 * withRelationMap). Warns of the sequence diagrams that mermaid cannot read (not drawn).
 */
export async function withRelations(
  model: C4Model,
  spec: SpecData,
  specRoot: string,
  models: ModelDiagram[] = [],
  children: ChildPage[] = [],
  sections: SpecSections = new Map(),
  takers: DrawingTaker[] = [],
): Promise<{ model: C4Model; pages: SitePage[]; held: Set<string>; classes: Map<string, string> }> {
  const overviewRelations = model.relations.filter((relation) => relation.tag === overviewTag);
  const pages: SitePage[] = [];
  const ids: string[] = [];
  const maps: { slug: string; ends: [string, string]; rest: RelationTexts["journey"]["rest"] }[] = [];
  const classes = new Map<string, string>();
  const modules = relationModules(specRoot, spec.entries);
  for (const slug of relationSlugs()) {
    const file = `${slug}.yaml`;
    const texts = parseRelationTexts(readFileSync(join(relationTextsDir, file), "utf8"), `relations/${file}`);
    const entry = relationEntry(slug, spec.entries);
    const found = entry?.dir
      ? await relationSpec(specRoot, entry.dir)
      : { sequences: [], unreadSequences: [], classes: [], unreadClasses: [], classCount: 0, shown: [] };
    for (const unread of found.unreadSequences) {
      console.warn(`relations/${slug} sequences: ${unread.id} is not drawn (${unread.reason})`);
    }
    // A drawing of ranges the relation's texts do not title is one of the page's models (texts/<slug>.yaml).
    const titled = texts.ranges ?? {};
    const own = models.filter(
      (candidate) => candidate.module === slug && (candidate.kind !== "ranges" || candidate.id in titled),
    );
    const page = relationPage(slug, entry, overviewRelations, texts, found, own);
    const below = children.filter((child) => child.module === slug);
    const scopes = pageScopes(
      modules.filter((module) => module.slug === slug),
      below,
    ).map((scope) => ({ ...scope, drawings: takers.find((taker) => taker.id === scope.id)?.drawings ?? [] }));
    pages.push(...pageTree(page, texts, scopes, sections, below, children));
    ids.push(texts.relation);
    for (const diagram of page.relation?.classes?.diagrams ?? []) classes.set(diagram.id, slug);
    if (page.relation) maps.push({ slug, ends: page.relation.ends, rest: texts.journey.rest });
  }
  const held = new Set(pages.flatMap((page) => (page.relation ?? page.relationShown)?.drawn ?? []).map(([id]) => id));
  const colored = { ...model, relations: colorRelations(model.relations, ids) };
  const drawn = maps.reduce((map, { slug, ends, rest }) => withRelationMap(map, slug, ends, rest), colored);
  return { model: drawn, pages, held, classes };
}

/**
 * The relation's page, with the parts of its texts the page shows and its links to its child pages, then its child
 * pages (`below`), each with the parts it shows. Throws when the parts cannot be split among the pages.
 */
function pageTree(
  page: SitePage,
  texts: RelationTexts,
  scopes: RelationPageScope[],
  sections: SpecSections,
  below: ChildPage[],
  children: ChildPage[],
): SitePage[] {
  if (!page.relation) return [page];
  const { ends } = page.relation;
  const split = splitRelation(page.relation, texts, scopes, sections, `relations/${page.viewId}`);
  if (split.errors.length > 0) throw new Error(`the texts do not match the specification:\n${split.errors.join("\n")}`);
  const top = split.pages.get(page.viewId) ?? { parts: { anchors: {} } };
  return [
    { ...page, relation: { ...top, ends }, ...childPageLinks(children, page.viewId) },
    ...childSitePages(below, children, relationColor.hex).map((child) => {
      const shown = split.pages.get(pageTexts(child));
      return shown ? { ...child, relationShown: shown } : child;
    }),
  ];
}
