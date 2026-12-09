import type { FlowDirection } from "../extract/types.ts";
import { parentOf } from "./elements.ts";
import { titleSize } from "./title-size.ts";
import type { C4Element, C4Model, C4Relation, C4View, ViewInclude } from "./types.ts";

// Elements are the smallest size (180x100) with the default title size, so that a whole diagram fits the screen at a
// zoom where its text is readable; an element whose title needs more room is larger (title-size.ts).
const specification = `specification {
  element actor {
    style {
      shape person
      color slate
      size xsmall
      textSize medium
    }
  }
  element system {
    style {
      color slate
      opacity 6%
    }
  }
  element container {
    style {
      size xsmall
      textSize medium
    }
  }
  element component {
    style {
      size xsmall
      textSize medium
    }
  }
  element grouping {
    style {
      color gray
      border dashed
      opacity 4%
    }
  }
  element external {
    style {
      color gray
      size xsmall
      textSize medium
    }
  }
`;

/** The kinds drawn as a box of the kind's size: the others are drawn around their children. */
const boxed = new Set<C4Element["kind"]>(["actor", "container", "component", "external"]);

const layoutDirections: Record<FlowDirection, string> = {
  TB: "TopBottom",
  BT: "BottomTop",
  LR: "LeftRight",
  RL: "RightLeft",
};

/** The model as LikeC4 DSL. */
export function printDsl(model: C4Model): string {
  const tags = model.views.map((view) => view.tag);
  return [
    specification,
    ...Object.entries(model.colors).map(([name, hex]) => `  color ${name} ${hex}`),
    ...tags.map((tag) => `  tag ${tag}`),
    "}",
    "",
    "model {",
    ...printElements(model.elements, undefined, 1),
    ...model.relations.map((relation) => `  ${printRelation(relation)}`),
    "}",
    "",
    "views {",
    ...model.views.flatMap((view) => printView(view, model.relations)),
    "}",
    "",
  ].join("\n");
}

function printElements(elements: C4Element[], parent: string | undefined, depth: number): string[] {
  return elements
    .filter((element) => parentOf(element.fqn) === parent)
    .flatMap((element) => {
      const pad = "  ".repeat(depth);
      const id = element.fqn.slice(parent ? parent.length + 1 : 0);
      const size = boxed.has(element.kind) ? titleSize(element.title) : "xsmall";
      const style = [
        ...(element.color ? [`color ${element.color}`] : []),
        ...(size === "xsmall" ? [] : [`size ${size}`]),
        ...(element.shape ? [`shape ${element.shape}`] : []),
      ];
      const body = [
        ...(element.description ? [`description ${markdown(element.description)}`] : []),
        ...(style.length > 0 ? ["style {", ...style.map((line) => `  ${line}`), "}"] : []),
      ].map((line) => `${pad}  ${line}`);
      const children = printElements(elements, element.fqn, depth + 1);
      return [`${pad}${id} = ${element.kind} ${quote(element.title)} {`, ...body, ...children, `${pad}}`];
    });
}

function printRelation(relation: C4Relation): string {
  const title = relation.title === undefined ? "" : ` ${quote(relation.title, true)}`;
  const arrow = relation.bidirectional ? "<->" : "->";
  const [from, to] = laidOut(relation);
  const styles = [
    ...(relation.laidOutBackward ? ["head none;", "tail normal;"] : []),
    ...(relation.color ? [`color ${relation.color};`, "line solid;"] : []),
  ];
  const style = styles.length > 0 ? ` style { ${styles.join(" ")} }` : "";
  return `${from} ${arrow} ${to}${title} { #${relation.tag}${style} }`;
}

/** The ends of the relation in the order the layout takes them. */
function laidOut(relation: C4Relation): [string, string] {
  return relation.laidOutBackward ? [relation.target, relation.source] : [relation.source, relation.target];
}

function printView(view: C4View, relations: C4Relation[]): string[] {
  const head = view.of ? `view ${view.id} of ${view.of} {` : `view ${view.id} {`;
  const pairs = relations
    .filter((relation) => relation.tag === view.tag)
    .map((relation) => laidOut(relation).join(" -> "));
  const repeated = [...new Set(pairs.filter((pair, index) => pairs.indexOf(pair) !== index))];
  // A view with faded elements draws relations to the module's boundary, whose labels would lie on the boundary's
  // title between ranks this close.
  const rankSeparation = view.include.some((entry) => entry.faded !== undefined) ? 80 : 40;
  return [
    `  ${head}`,
    `    title ${quote(view.title)}`,
    // The separations (between ranks, between nodes) are narrower than LikeC4's defaults, so that a whole diagram fits
    // the screen at a zoom where its labels are readable.
    `    autoLayout ${layoutDirections[view.direction]} ${rankSeparation} 30`,
    ...view.include.map((entry) => `    include ${printInclude(entry)}`),
    // LikeC4 merges the relations between the same two elements into one edge titled `[...]`.
    ...repeated.map((pair) => `    include ${pair} with { multiple true }`),
    // Each view shows the relations of its own diagram only: without this, a relation of another view whose ends are
    // inside the visible elements would be drawn as a relation derived from it.
    `    exclude * -> * where tag is not #${view.tag}`,
    "  }",
  ];
}

// A faded element stays at the smallest size even when its title would need a larger one at the medium text size.
function printInclude(entry: ViewInclude): string {
  const sized = entry.title === undefined ? undefined : titleSize(entry.title);
  const size = entry.size ?? (entry.faded === undefined ? sized : "xsmall");
  const overrides = [
    // A view's own title of an element may break its line where the texts say (LikeC4 keeps the title's line breaks).
    ...(entry.title === undefined ? [] : [`title ${quote(entry.title, true)}`]),
    ...(size ? [`size ${size}`] : []),
    ...(entry.faded === undefined ? [] : [`color ${entry.faded}`, "textSize xsmall"]),
    ...(entry.description === undefined ? [] : [`description ${markdown(entry.description)}`]),
    ...(entry.navigateTo === undefined ? [] : [`navigateTo ${entry.navigateTo}`]),
  ];
  return overrides.length === 0 ? entry.fqn : `${entry.fqn} with { ${overrides.join(" ")} }`;
}

function quote(text: string, keepBreaks = false): string {
  const escaped = text.replace(/\\/g, "\\\\").replace(/'/g, "\\'");
  return `'${keepBreaks ? escaped : escaped.replace(/\n/g, " ")}'`;
}

/** A Markdown string (triple quotes): code spans of the specification stay code spans in the details. */
function markdown(text: string): string {
  if (text.includes("'''")) throw new Error(`a description with ''' cannot be quoted: ${text}`);
  return `'''\n${text}\n'''`;
}
