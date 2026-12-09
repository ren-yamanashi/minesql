import type { StateTexts } from "../c4/texts.ts";
import { type MainFlowTexts, mainFlowIds } from "../c4/texts-yaml-views.ts";
import type { TableGroup } from "../extract/module-tables.ts";
import type { FlowArrow, FlowGroup, FlowStep } from "../extract/process-flows.ts";
import type { PageBand } from "./bands.ts";
import type { PageChoiceTable } from "./choices.ts";
import type { PageCompare } from "./compare.ts";
import type { PageFormula } from "./formulas.ts";
import type { PageInterval } from "./intervals.ts";
import type { PageJoin } from "./joins.ts";
import type { PageLinks } from "./links.ts";
import type { PageByteBand, PageMatrix } from "./model-tables.ts";
import type { PageProse } from "./prose.ts";
import type { PageSpecTables } from "./spec-tables.ts";
import type { PageRanges } from "./ranges.ts";
import type { PageScenarios } from "./scenarios.ts";
import { groupSequences, openingSections, type PageSequence, sequenceTitleErrors } from "./sequences.ts";
import type { StagePage } from "./stages.ts";
import { groupStates, type PageStateDiagram, stateTextErrors } from "./states.ts";
import type { PageSyntax } from "./syntax.ts";
import type { PageTimeline } from "./timelines.ts";
import type { PageTree } from "./trees.ts";

/** A flowchart of the page's 処理の流れ as the page draws it. */
export interface PageFlow {
  id: string;
  /** Empty when the page shows no title above the flowchart. */
  title: string;
  /** Orders the page's flowcharts and sequence diagrams as the documents write them. */
  at: number;
  source: string;
  vertices: FlowStep[];
  arrows: FlowArrow[];
  /** The child pages the boxes of the flowchart open, keyed by the box's id (see site/stages.ts). */
  pages?: Record<string, StagePage>;
}

/**
 * The flowcharts, the sequence diagrams, the state diagrams, the tables the reader picks a row of, the interval
 * diagrams, the drawings of links and of ranges, the flows on one axis of time, the trees, the scenarios, the bands,
 * the matrices, the byte tables drawn as bands, the formulas, the sections laid side by side, and the tables and the
 * sections shown as written of a page, or of a part of the storage engine (`part`).
 */
export interface PageFlowGroup {
  part?: string;
  flows: PageFlow[];
  sequences?: PageSequence[];
  states?: PageStateDiagram[];
  choices?: PageChoiceTable[];
  specTables?: PageSpecTables[];
  prose?: PageProse[];
  intervals?: PageInterval[];
  links?: PageLinks[];
  ranges?: PageRanges[];
  timelines?: PageTimeline[];
  trees?: PageTree[];
  scenarios?: PageScenarios[];
  /** The syntax diagrams of the grammar rules of models/ (see site/syntax.ts). */
  syntax?: PageSyntax[];
  bands?: PageBand[];
  matrices?: PageMatrix[];
  /**
   * The byte tables of models/ and of other pages drawn as bands (see site/model-tables.ts), and on a page of byte
   * tables its own (see site/layouts.ts layoutBands).
   */
  byteBands?: PageByteBand[];
  formulas?: PageFormula[];
  compares?: PageCompare[];
  /** The items of the specification shown below a diagram, keyed by the diagram's id. */
  notes?: Record<string, PageNote[]>;
  /** Which items of the page's drawings light which items of others (see site/joins.ts). */
  joins?: PageJoin[];
}

/** An item of the specification shown below a diagram (Markdown), with the items nested in it. */
export interface PageNote {
  text: string;
  children: PageNote[];
}

/** The texts of the notes and of the notes nested in them, in the order written. */
export function noteTexts(notes: PageNote[]): string[] {
  return notes.flatMap((note) => [note.text, ...noteTexts(note.children)]);
}

/** The titles of the page's flowcharts as the specification gives them (the subsection's heading), keyed by id. */
export function generatedFlowTitles(groups: FlowGroup[]): Record<string, string> {
  return Object.fromEntries(groups.flatMap((group) => group.flows).map((flow) => [flow.id, flow.heading ?? ""]));
}

/**
 * The page's flowcharts and sequence diagrams with the titles of the page's texts (`titles` and `sequenceTitles`), and
 * its state diagrams laid out as `stateTexts` says, without the groups that have none to draw. The envelopes of the
 * sequence diagrams open the byte tables of `tableGroups`, matched by the titles the specification gives them, and the
 * messages `opens` names open the tables it says. Throws, listing every mismatch, when the texts lack a diagram of the
 * specification or have one it does not have, and when `opens` names a message the page's diagrams do not have.
 * `drawnLists` are the lists of the sections state diagrams of models/ draw (see stateTextErrors).
 */
export function pageFlows(
  groups: FlowGroup[],
  titles: Record<string, string> | undefined,
  where: string,
  sequenceTitles?: Record<string, string>,
  tableGroups: TableGroup[] = [],
  stateTexts?: Record<string, StateTexts>,
  drawnLists: ReadonlySet<string> = new Set(),
  opens: Record<string, Record<string, string>> = {},
): PageFlowGroup[] {
  const ids = groups.flatMap((group) => group.flows.map((flow) => flow.id));
  const specified = [...ids, ...groups.flatMap((group) => group.unread.map((flow) => flow.id))];
  const written = Object.keys(titles ?? {});
  const tables = tableGroups.flatMap((group) => group.tables);
  const opened = groups.map((group) => openedSequences(group, sequenceTitles, tables, opens));
  const errors = [
    ...ids.filter((id) => !written.includes(id)).map((id) => `${where} flows: no title for ${id}`),
    ...written.filter((id) => !specified.includes(id)).map((id) => `${where} flows: ${id} is not in the specification`),
    ...sequenceTitleErrors(groups, sequenceTitles, where),
    ...stateTextErrors(groups, stateTexts, where, drawnLists),
    ...Object.keys(opens)
      .filter((id) => !groups.some((group) => group.sequences.some((sequence) => sequence.id === id)))
      .map((id) => `${where} opens: ${id} is not a sequence diagram of the page`),
    ...opened.flatMap((found) => found.unmatched.map((error) => `${where} opens ${error}`)),
  ];
  if (errors.length > 0) throw new Error(`the texts do not match the specification:\n${errors.join("\n")}`);
  return groups
    .flatMap((group, index) => {
      const drawn = group.flows.length > 0 || group.sequences.length > 0 || group.states.length > 0;
      return drawn ? [{ group, sequences: opened[index]?.sequences ?? [] }] : [];
    })
    .map(({ group, sequences }) => {
      const states = groupStates(group, stateTexts);
      return {
        ...(group.part === undefined ? {} : { part: group.part }),
        flows: group.flows.map(({ heading: _heading, section: _section, ...flow }) => ({
          ...flow,
          title: titles?.[flow.id] ?? "",
        })),
        ...(sequences.length > 0 ? { sequences } : {}),
        ...(states.length > 0 ? { states } : {}),
      };
    });
}

/**
 * The group's sequence diagrams as groupSequences makes them, with the messages `opens` names (keyed by the diagram's
 * id) opening the tables it says, and the messages it names that a diagram does not have.
 */
function openedSequences(
  group: FlowGroup,
  titles: Record<string, string> | undefined,
  tables: TableGroup["tables"],
  opens: Record<string, Record<string, string>>,
): { sequences: PageSequence[]; unmatched: string[] } {
  const unmatched: string[] = [];
  const sequences = groupSequences(group, titles, tables).map((sequence) => {
    const named = opens[sequence.id];
    if (!named) return sequence;
    const opening = openingSections(sequence, named);
    unmatched.push(...opening.unmatched.map((name) => `${sequence.id}: no message is ${name}`));
    return opening.sequence;
  });
  return { sequences, unmatched };
}

/** The diagram of the page's 処理の流れ drawn first under its heading, before the others under theirs. */
export interface MainFlow {
  heading: string;
  restHeading: string;
  group: PageFlowGroup;
}

/**
 * The page's flowcharts and sequence diagrams split into the main ones (`main.id`, one id or a list of ids) and the
 * others, without the groups left with neither. Several main diagrams are drawn in the order of the list, wherever
 * their documents put them. Throws, listing every mismatch, when the page has no diagram or more than one with an id of
 * the list, and when the list has an id twice.
 */
export function takeMainFlow(
  groups: PageFlowGroup[],
  main: MainFlowTexts,
  where: string,
): { main: MainFlow; rest: PageFlowGroup[] } {
  const ids = mainFlowIds(main);
  const found = ids.map((id) => ({
    id,
    flows: groups.flatMap((group) => group.flows).filter((flow) => flow.id === id),
    sequences: groups.flatMap((group) => group.sequences ?? []).filter((sequence) => sequence.id === id),
  }));
  const errors = [
    ...ids.filter((id, index) => ids.indexOf(id) !== index).map((id) => `${where} mainFlow: ${id} is named twice`),
    ...found
      .filter(({ flows, sequences }) => flows.length + sequences.length !== 1)
      .map(({ id, flows, sequences }) => {
        const many = flows.length + sequences.length === 0 ? "no diagram" : "more than one diagram";
        return `${where} mainFlow: ${many} of the page is ${id}`;
      }),
  ];
  if (errors.length > 0) throw new Error(`the texts do not match the specification:\n${errors.join("\n")}`);
  const ordered = <T extends { at: number }>(drawing: T, index: number): T =>
    ids.length > 1 ? { ...drawing, at: index } : drawing;
  const flows = found.flatMap((one, index) => one.flows.map((flow) => ordered(flow, index)));
  const sequences = found.flatMap((one, index) => one.sequences.map((sequence) => ordered(sequence, index)));
  const rest = groups
    .map((group) => {
      const others = (group.sequences ?? []).filter((sequence) => !ids.includes(sequence.id));
      const { sequences: _sequences, ...kept } = group;
      return {
        ...kept,
        flows: group.flows.filter((flow) => !ids.includes(flow.id)),
        ...(others.length > 0 ? { sequences: others } : {}),
      };
    })
    .filter(
      (group) =>
        group.flows.length > 0 ||
        [
          group.sequences,
          group.states,
          group.choices,
          group.intervals,
          group.links,
          group.ranges,
          group.timelines,
          group.trees,
          group.scenarios,
          group.syntax,
          group.bands,
          group.matrices,
          group.byteBands,
          group.formulas,
          group.compares,
        ].some((drawn) => drawn !== undefined),
    );
  const notes = ids.flatMap((id) => {
    const own = groups.flatMap((group) => group.notes?.[id] ?? []);
    return own.length > 0 ? [[id, own] as const] : [];
  });
  return {
    main: {
      heading: main.heading,
      restHeading: main.restHeading,
      group: {
        flows,
        ...(sequences.length > 0 ? { sequences } : {}),
        ...(notes.length > 0 ? { notes: Object.fromEntries(notes) } : {}),
      },
    },
    rest,
  };
}
