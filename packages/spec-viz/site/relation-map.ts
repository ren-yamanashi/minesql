import { fadedColorName, fadedHex, neutralColor } from "../c4/colors.ts";
import { overviewTag } from "../c4/overview.ts";
import type { C4Model, C4Relation } from "../c4/types.ts";

/** The element of the overview that stands for the rest of the statement's way, and the title the map gives it. */
export interface MapRest {
  element: string;
  title: string;
}

/** The id of the LikeC4 view of the relation's map. */
export function mapViewId(slug: string): string {
  return `${slug}_map`;
}

/**
 * The model with the map of the relation `ends` of the overview: a view of the two ends and the relation between them,
 * and of `rest`, faded under its title, with the overview's relations among them (the relation of the page in its
 * color). The ends and `rest` keep their parents in the overview. Throws, listing every mismatch, when the overview
 * lacks `rest` or has no relation between it and an end.
 */
export function withRelationMap(model: C4Model, slug: string, ends: [string, string], rest: MapRest): C4Model {
  const where = `relations/${slug} journey rest`;
  const element = model.elements.find((candidate) => candidate.fqn === rest.element);
  const shown = [...ends, rest.element];
  const relations = model.relations.filter(
    (relation) => relation.tag === overviewTag && shown.includes(relation.source) && shown.includes(relation.target),
  );
  const errors = [
    ...(element ? [] : [`${where}: ${rest.element} is not an element of the overview`]),
    ...(relations.some((relation) => [relation.source, relation.target].includes(rest.element))
      ? []
      : [`${where}: the overview has no relation between ${rest.element} and ${ends.join(" or ")}`]),
  ];
  if (errors.length > 0) throw new Error(`the texts do not match the specification:\n${errors.join("\n")}`);
  const id = mapViewId(slug);
  const parents = model.elements
    .map((candidate) => candidate.fqn)
    .filter((fqn) => shown.some((end) => end.startsWith(`${fqn}.`)));
  const faded = fadedColorName(element?.color);
  const copied: C4Relation[] = relations.map((relation) => ({ ...relation, tag: id }));
  return {
    ...model,
    colors: { ...model.colors, [faded]: fadedHex((element?.color && model.colors[element.color]) ?? neutralColor) },
    relations: [...model.relations, ...copied],
    views: [
      ...model.views,
      {
        id,
        title: slug,
        direction: "TB",
        tag: id,
        include: [
          ...parents.map((fqn) => ({ fqn })),
          ...ends.map((fqn) => ({ fqn })),
          { fqn: rest.element, title: rest.title, faded },
        ],
      },
    ],
  };
}
