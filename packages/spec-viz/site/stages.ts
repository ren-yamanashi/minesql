import type { StageTexts } from "../c4/texts-yaml-parts.ts";
import type { ChildPage } from "./children.ts";
import type { PageFlow, PageFlowGroup } from "./flows.ts";
import type { SitePage } from "./pages.ts";
import type { ShownParts } from "./relation-split.ts";
import { allSteps, type PageNode, type PageSequence, type PageSequenceNote } from "./sequences.ts";

/** The child page a stage of a flow opens: its path and its title. */
export interface StagePage {
  path: string;
  title: string;
}

interface Opening {
  child: ChildPage;
  stage: StageTexts;
}

/** What the openings of a page found: the children whose drawing the page plays, and the stage each child took. */
interface Found {
  drawn: Set<ChildPage>;
  /** The child that took a stage, keyed by `<drawing> <note's text or box's id>`. */
  taken: Map<string, ChildPage>;
  errors: string[];
}

/**
 * The pages with the stages of their flows opening the child pages whose texts name them (`stage`): the note of a
 * sequence diagram whose text starts with the words of `note`, or the box `box` of a flowchart, among the diagrams the
 * page above plays (its flows, its main flow, and the main flow of its relation). Throws, listing every mismatch: a
 * drawing the page above does not play, words no note or more than one note of the diagram starts with, a box the
 * flowchart does not have, a note given for a flowchart or a box for a sequence diagram, and a stage two pages take.
 */
export function withStages(pages: SitePage[], children: ChildPage[]): SitePage[] {
  const found: Found = { drawn: new Set(), taken: new Map(), errors: [] };
  const staged = pages.map((page) => {
    const openings = children.flatMap((child) =>
      child.stage !== undefined && `/${child.parent}` === page.path ? [{ child, stage: child.stage }] : [],
    );
    return openings.length === 0 ? page : stagedPage(page, openings, found);
  });
  const unplayed = children.filter((child) => child.stage !== undefined && !found.drawn.has(child));
  const errors = [
    ...unplayed.map(
      (child) =>
        `${child.id} stage: ${child.stage?.drawing ?? ""} is not a sequence diagram or a flowchart the page above plays`,
    ),
    ...found.errors,
  ];
  if (errors.length > 0) throw new Error(`the texts do not match the specification:\n${errors.join("\n")}`);
  return staged;
}

function stagedPage(page: SitePage, openings: Opening[], found: Found): SitePage {
  const of = (id: string) => openings.filter((opening) => opening.stage.drawing === id);
  const sequence = (one: PageSequence) => stagedSequence(one, of(one.id), found);
  const group = (one: PageFlowGroup): PageFlowGroup => ({
    ...one,
    flows: one.flows.map((flow) => stagedFlow(flow, of(flow.id), found)),
    ...(one.sequences ? { sequences: one.sequences.map(sequence) } : {}),
  });
  const shown = <T extends { parts: ShownParts }>(holder: T): T => {
    const inside = holder.parts.inside;
    if (!inside?.flow?.sequence) return holder;
    const flow = { ...inside.flow, sequence: sequence(inside.flow.sequence) };
    return { ...holder, parts: { ...holder.parts, inside: { ...inside, flow } } };
  };
  return {
    ...page,
    ...(page.flows ? { flows: page.flows.map(group) } : {}),
    ...(page.mainFlow ? { mainFlow: { ...page.mainFlow, group: group(page.mainFlow.group) } } : {}),
    ...(page.relation ? { relation: shown(page.relation) } : {}),
    ...(page.relationShown ? { relationShown: shown(page.relationShown) } : {}),
  };
}

/** Records that `child` takes the stage `at` of the drawing, or why it cannot: another page takes it. */
function take(found: Found, child: ChildPage, drawing: string, at: string): boolean {
  const key = `${drawing} ${at}`;
  const taker = found.taken.get(key);
  if (taker !== undefined && taker !== child) {
    found.errors.push(`${child.id} stage: ${at} of ${drawing} opens another page`);
    return false;
  }
  found.taken.set(key, child);
  return true;
}

const pageOf = ({ path, title }: ChildPage): StagePage => ({ path, title });

function stagedSequence(sequence: PageSequence, openings: Opening[], found: Found): PageSequence {
  const notes = allSteps(sequence.nodes).filter((step): step is PageSequenceNote => step.kind === "note");
  const pages = new Map<PageSequenceNote, StagePage>();
  for (const { child, stage } of openings) {
    found.drawn.add(child);
    const where = `${child.id} stage`;
    if (!("note" in stage)) {
      found.errors.push(`${where}: ${sequence.id} is a sequence diagram, whose stages are notes`);
      continue;
    }
    const matched = notes.filter((note) => note.text.startsWith(stage.note));
    const [note] = matched;
    if (matched.length !== 1 || !note) {
      const count = matched.length === 0 ? "no note" : "more than one note";
      found.errors.push(`${where}: ${count} of ${sequence.id} starts with ${stage.note}`);
      continue;
    }
    if (take(found, child, sequence.id, note.text)) pages.set(note, pageOf(child));
  }
  if (pages.size === 0) return sequence;
  const open = (node: PageNode): PageNode => {
    if (node.kind === "block") {
      return { ...node, branches: node.branches.map((branch) => ({ ...branch, nodes: branch.nodes.map(open) })) };
    }
    if (node.kind !== "note") return node;
    const page = pages.get(node);
    return page === undefined ? node : { ...node, page };
  };
  return { ...sequence, nodes: sequence.nodes.map(open) };
}

function stagedFlow(flow: PageFlow, openings: Opening[], found: Found): PageFlow {
  const pages: Record<string, StagePage> = {};
  for (const { child, stage } of openings) {
    found.drawn.add(child);
    const where = `${child.id} stage`;
    if (!("box" in stage)) {
      found.errors.push(`${where}: ${flow.id} is a flowchart, whose stages are boxes`);
    } else if (!flow.vertices.some((vertex) => vertex.id === stage.box)) {
      found.errors.push(`${where}: ${stage.box} is not a box of ${flow.id}`);
    } else if (take(found, child, flow.id, stage.box)) {
      pages[stage.box] = pageOf(child);
    }
  }
  return Object.keys(pages).length === 0 ? flow : { ...flow, pages };
}
