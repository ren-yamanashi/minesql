import { parse, stringify } from "yaml";
import type { PageTexts, TableTexts } from "./texts.ts";
import { coverageTexts } from "./texts-yaml-coverage.ts";
import { additionTexts, liftTexts } from "./texts-yaml-diagrams.ts";
import { choiceTexts, classTexts, intervalTexts, wordLists } from "./texts-yaml-drawings.ts";
import { badgeTexts, bandTexts, childTexts, compareTexts, formulaTexts, matrixTexts } from "./texts-yaml-parts.ts";
import { treeTexts } from "./texts-yaml-trees.ts";
import { mainFlowTexts, stateTexts, viewTexts } from "./texts-yaml-views.ts";
import { isRecord, text, textList, textMapping } from "./yaml-values.ts";

const keys = [
  "purpose",
  "elements",
  "relations",
  "titles",
  "journey",
  "mainFlow",
  "layouts",
  "undrawn",
  "flows",
  "breaks",
  "flowOutside",
  "sequences",
  "participants",
  "states",
  "views",
  "classes",
  "notes",
  "notesFrom",
  "choices",
  "intervals",
  "links",
  "ranges",
  "timelines",
  "trees",
  "scenarios",
  "bands",
  "coverage",
  "children",
  "badges",
  "compare",
  "matrices",
  "formulas",
  "tables",
  "prose",
  "syntax",
  "opens",
  "additions",
  "lifts",
  "openedBy",
  "outside",
  "drawings",
  "order",
  "leadsTo",
];

/**
 * A page's texts as YAML: the mappings `elements` and `relations` from ids to texts, and the other keys of PageTexts if
 * it has any.
 */
export function printTexts(texts: PageTexts): string {
  return stringify(texts, { lineWidth: 0 });
}

/** Reads a page's texts; `where` names the file in the errors. A key without a value has no text. */
export function parseTexts(yaml: string, where: string): PageTexts {
  const document: unknown = parse(yaml);
  if (!isRecord(document)) throw new Error(`${where}: not a mapping`);
  const unknownKeys = Object.keys(document).filter((key) => !keys.includes(key));
  if (unknownKeys.length > 0) throw new Error(`${where}: unknown keys ${unknownKeys.join(", ")}`);
  const { purpose, titles, journey, mainFlow, layouts, undrawn, flows, sequences, states, views } = document;
  const { classes, notes, choices, intervals, links, ranges, trees, scenarios, coverage } = document;
  return {
    ...drawingParts(document, where),
    ...(purpose === undefined ? {} : { purpose: text(purpose, `${where} purpose`) }),
    elements: textMapping(document["elements"], `${where} elements`),
    relations: textMapping(document["relations"], `${where} relations`),
    ...(titles === undefined ? {} : { titles: textMapping(titles, `${where} titles`) }),
    ...(journey === undefined ? {} : { journey: textList(journey, `${where} journey`) }),
    ...(mainFlow === undefined ? {} : { mainFlow: mainFlowTexts(mainFlow, `${where} mainFlow`) }),
    ...(layouts === undefined ? {} : { layouts: tableTexts(layouts, `${where} layouts`) }),
    ...(undrawn === undefined ? {} : { undrawn: textMapping(undrawn, `${where} undrawn`) }),
    ...(flows === undefined ? {} : { flows: textMapping(flows, `${where} flows`) }),
    ...(sequences === undefined ? {} : { sequences: textMapping(sequences, `${where} sequences`) }),
    ...(states === undefined ? {} : { states: stateTexts(states, `${where} states`) }),
    ...(views === undefined ? {} : { views: viewTexts(views, `${where} views`) }),
    ...(classes === undefined ? {} : { classes: classTexts(classes, `${where} classes`) }),
    ...(notes === undefined ? {} : { notes: wordLists(notes, `${where} notes`) }),
    ...(choices === undefined ? {} : { choices: choiceTexts(choices, `${where} choices`) }),
    ...(intervals === undefined ? {} : { intervals: intervalTexts(intervals, `${where} intervals`) }),
    ...(links === undefined ? {} : { links: textMapping(links, `${where} links`) }),
    ...(ranges === undefined ? {} : { ranges: textMapping(ranges, `${where} ranges`) }),
    ...(trees === undefined ? {} : { trees: treeTexts(trees, `${where} trees`) }),
    ...(scenarios === undefined ? {} : { scenarios: textMapping(scenarios, `${where} scenarios`) }),
    ...(coverage === undefined ? {} : { coverage: coverageTexts(coverage, `${where} coverage`) }),
  };
}

function drawingParts(document: Record<string, unknown>, where: string): Partial<PageTexts> {
  const { children, badges, compare, matrices, bands, formulas, tables, prose, syntax } = document;
  const { notesFrom, breaks, timelines, opens, additions, lifts, openedBy, outside, drawings, order } = document;
  const { flowOutside, leadsTo, participants } = document;
  return {
    ...(flowOutside === undefined ? {} : { flowOutside: textMappings(flowOutside, `${where} flowOutside`) }),
    ...(participants === undefined ? {} : { participants: textMappings(participants, `${where} participants`) }),
    ...(leadsTo === undefined ? {} : { leadsTo: wordLists(leadsTo, `${where} leadsTo`) }),
    ...(drawings === undefined ? {} : { drawings: textList(drawings, `${where} drawings`) }),
    ...(outside === undefined ? {} : { outside: textList(outside, `${where} outside`) }),
    ...(order === undefined ? {} : { order: wordLists(order, `${where} order`) }),
    ...(opens === undefined ? {} : { opens: textMappings(opens, `${where} opens`) }),
    ...(additions === undefined ? {} : { additions: additionTexts(additions, `${where} additions`) }),
    ...(lifts === undefined ? {} : { lifts: liftTexts(lifts, `${where} lifts`) }),
    ...(openedBy === undefined ? {} : { openedBy: openedByTexts(openedBy, `${where} openedBy`) }),
    ...(syntax === undefined ? {} : { syntax: textMapping(syntax, `${where} syntax`) }),
    ...(timelines === undefined ? {} : { timelines: textMapping(timelines, `${where} timelines`) }),
    ...(notesFrom === undefined ? {} : { notesFrom: wordLists(notesFrom, `${where} notesFrom`) }),
    ...(breaks === undefined ? {} : { breaks: textMappings(breaks, `${where} breaks`) }),
    ...(children === undefined ? {} : { children: childTexts(children, `${where} children`) }),
    ...(tables === undefined ? {} : { tables: wordLists(tables, `${where} tables`) }),
    ...(prose === undefined ? {} : { prose: textList(prose, `${where} prose`) }),
    ...(badges === undefined ? {} : { badges: badgeTexts(badges, `${where} badges`) }),
    ...(compare === undefined ? {} : { compare: compareTexts(compare, `${where} compare`) }),
    ...(matrices === undefined ? {} : { matrices: matrixTexts(matrices, `${where} matrices`) }),
    ...(bands === undefined ? {} : { bands: bandTexts(bands, `${where} bands`) }),
    ...(formulas === undefined ? {} : { formulas: formulaTexts(formulas, `${where} formulas`) }),
  };
}

function tableTexts(value: unknown, where: string): Record<string, TableTexts> {
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  return Object.fromEntries(
    Object.entries(value).map(([id, table]) => {
      if (!isRecord(table)) throw new Error(`${where}: ${id} is not a mapping`);
      const title = table["title"];
      if (typeof title !== "string") throw new Error(`${where}: the title of ${id} is not a string`);
      const opens = table["opens"];
      return [
        id,
        {
          title,
          fields: textMapping(table["fields"], `${where} ${id} fields`),
          ...(opens === undefined ? {} : { opens: textMapping(opens, `${where} ${id} opens`) }),
        },
      ];
    }),
  );
}

/** The element (its fqn) whose box opens the page, or a list of them that is not empty, keyed by the view's id. */
function openedByTexts(value: unknown, where: string): Record<string, string | string[]> {
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  return Object.fromEntries(
    Object.entries(value).map(([view, boxes]) => {
      const at = `${where} ${view}`;
      if (!Array.isArray(boxes)) return [view, text(boxes, at)];
      if (boxes.length === 0) throw new Error(`${at}: an empty list`);
      return [view, textList(boxes, at)];
    }),
  );
}

/**
 * Mappings of texts keyed by an id (`breaks`: the labels of the boxes of a flowchart, keyed by the box's id;
 * `flowOutside`: the values of the boxes of a flowchart drawn faded, keyed by the box's id; `opens`: the tables the
 * messages of a sequence diagram open, keyed by the message; `participants`: the names the participants of a sequence
 * diagram are drawn by, keyed by the names it shows).
 */
function textMappings(value: unknown, where: string): Record<string, Record<string, string>> {
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  return Object.fromEntries(Object.entries(value).map(([id, mapping]) => [id, textMapping(mapping, `${where} ${id}`)]));
}
