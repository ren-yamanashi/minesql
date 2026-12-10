import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { beforeAll, describe, expect, it } from "vite-plus/test";
import { overviewTag } from "../c4/overview.ts";
import type { C4Model } from "../c4/types.ts";
import { acrossModules } from "../extract/across-documents.ts";
import type { ModelDiagram } from "../extract/models.ts";
import { specData } from "../extract/spec-data.ts";
import type { SpecData } from "../extract/types.ts";
import { mapViewId } from "../site/relation-map.ts";
import { parseRelationTexts, type RelationTexts } from "../site/relation-texts.ts";
import { relationColor, relationEntry } from "../site/relations.ts";
import { modelsDir, readModelDiagrams } from "./module-pages.ts";
import { relationModules, relationSlugs, relationTextsDir, withRelations } from "./relation-pages.ts";
import { specRoot } from "./spec-model.ts";

// The functions read the specification and the texts of the relations, which takes a few seconds.
const readingTime = 30_000;

let spec: SpecData;
let models: ModelDiagram[];
beforeAll(async () => {
  spec = await specData(specRoot);
  models = await readModelDiagrams(
    modelsDir,
    [...spec.modules, ...acrossModules(specRoot, spec.entries)],
    relationSlugs(),
  );
}, readingTime);

const textsOf = (slug: string): RelationTexts =>
  parseRelationTexts(readFileSync(join(relationTextsDir, `${slug}.yaml`), "utf8"), `relations/${slug}.yaml`);

/** The two ends of the relation `slug` in the model the tests give: elements of their own, named after the slug. */
const endsOf = (slug: string): [string, string] => [`${slug}_from`, `${slug}_to`];

/**
 * A model whose overview has each relation of the texts between its two ends (endsOf), and the element of the rest of
 * its way joined to an end.
 */
function relationsModel(): C4Model {
  const relations = relationSlugs().map((slug) => ({ slug, texts: textsOf(slug), ends: endsOf(slug) }));
  return {
    colors: {},
    elements: relations.flatMap(({ texts, ends }) => [
      ...ends.map((fqn) => ({ fqn, kind: "container" as const, title: fqn })),
      { fqn: texts.journey.rest.element, kind: "container" as const, title: texts.journey.rest.element },
    ]),
    relations: relations.flatMap(({ texts, ends: [from, to] }) => [
      { id: texts.relation, source: from, target: to, tag: overviewTag },
      { id: `${to} -> rest`, source: to, target: texts.journey.rest.element, tag: overviewTag },
    ]),
    views: [],
  };
}

describe("relationSlugs", () => {
  it("names each YAML file of the texts of the relations by its name without the extension, in the order of the names", () => {
    // GIVEN
    const files = readdirSync(relationTextsDir).filter((file) => file.endsWith(".yaml"));

    // WHEN
    const result = relationSlugs();

    // THEN
    expect(result.map((slug) => `${slug}.yaml`)).toEqual(files.toSorted());
  });
});

describe("relationModules", () => {
  it("reads each relation with texts as a module of its directory, standing for no element of the overview and drawing no parts", () => {
    // WHEN
    const result = relationModules(specRoot, spec.entries);

    // THEN
    expect(result.map((module) => module.slug)).toEqual(relationSlugs());
    for (const module of result) {
      const dir = relationEntry(module.slug, spec.entries)?.dir;
      expect([module.entry.dir, module.overviewId, module.parts]).toEqual([dir, "", []]);
      expect(module.sources.length).toBeGreaterThan(0);
      expect(
        module.sources.filter((source) => !source.startsWith(`${dir}/`) || !existsSync(join(specRoot, source))),
      ).toEqual([]);
    }
  });

  it("leaves out a relation without a row of the module table", () => {
    // WHEN
    const result = relationModules(specRoot, []);

    // THEN
    expect(result).toEqual([]);
  });
});

describe("withRelations", () => {
  it(
    "makes the page of each relation between the ends of its line in the overview, colors the line, and adds the map of the relation",
    async () => {
      // GIVEN
      const model = relationsModel();

      // WHEN
      const result = await withRelations(model, spec, specRoot, models);

      // THEN
      const slugs = relationSlugs();
      const relationPages = result.pages.filter((page) => page.relation);
      expect(relationPages.map((page) => [page.path, page.relation?.ends])).toEqual(
        slugs.map((slug) => [`/${slug}`, endsOf(slug)]),
      );
      const lines = slugs.map((slug) => textsOf(slug).relation);
      expect(
        result.model.relations
          .filter((relation) => relation.tag === overviewTag && lines.includes(relation.id))
          .map((relation) => relation.color),
      ).toEqual(lines.map(() => relationColor.name));
      expect(result.model.views.map((view) => view.id)).toEqual(slugs.map(mapViewId));
      const drawn = result.pages.flatMap((page) => (page.relation ?? page.relationShown)?.drawn ?? []);
      expect([...result.held]).toEqual([...new Set(drawn.map(([id]) => id))]);
    },
    readingTime,
  );

  it(
    "throws when the overview has no line of a relation's texts",
    async () => {
      // GIVEN
      const model: C4Model = { ...relationsModel(), relations: [] };

      // WHEN
      const made = withRelations(model, spec, specRoot, models);

      // THEN
      const [slug] = relationSlugs();
      await expect(made).rejects.toThrow(
        `relations/${slug} relation: ${slug === undefined ? "" : textsOf(slug).relation} is not a relation of the overview`,
      );
    },
    readingTime,
  );
});
