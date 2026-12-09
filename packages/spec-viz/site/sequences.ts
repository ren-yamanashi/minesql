import type { ByteTable } from "../extract/byte-tables.ts";
import type { FlowGroup } from "../extract/process-flows.ts";
import type {
  Participant,
  ParticipantBox,
  SequenceMessage,
  SequenceNode,
  SequenceNote,
} from "../extract/sequence-diagram.ts";
import type { StagePage } from "./stages.ts";

/** A message as the stage plays it. */
export interface PageMessage extends SequenceMessage {
  /** What the message opens to: a byte table, or a section of the specification. */
  opens?: string;
  /** The path of the page that has the table the message opens, when it is not the message's page. */
  opensPage?: string;
  /** The state the message puts its sender in, as the message says it (`状態を<state>にする`). */
  state?: string;
  /** The badges the message puts on participants (by id), shown from the message on (see site/badges.ts). */
  badges?: { participant: string; badge: string }[];
}

/** A note as the stage plays it. */
export interface PageSequenceNote extends SequenceNote {
  /** The child page the stage the note begins opens (see site/stages.ts). */
  page?: StagePage;
}

export type PageStep = PageMessage | PageSequenceNote;

export interface PageBlock {
  kind: "block";
  block: string;
  branches: { label: string; nodes: PageNode[] }[];
}

export type PageNode = PageStep | PageBlock;

/** Every message and note of the diagram in the order written, those of every branch of every block. */
export function allSteps(nodes: PageNode[]): PageStep[] {
  return nodes.flatMap((node) =>
    node.kind === "block" ? node.branches.flatMap((branch) => allSteps(branch.nodes)) : [node],
  );
}

/** A sequence diagram of the page's 処理の流れ as the page plays it on a stage. */
export interface PageSequence {
  id: string;
  /** Empty when the page shows no title above the stage. */
  title: string;
  /** Orders the page's flowcharts and sequence diagrams as the documents write them. */
  at: number;
  participants: Participant[];
  boxes: ParticipantBox[];
  nodes: PageNode[];
}

/** The titles of the page's sequence diagrams as the specification gives them (the heading), keyed by id. */
export function generatedSequenceTitles(groups: FlowGroup[]): Record<string, string> {
  return Object.fromEntries(
    groups.flatMap((group) => group.sequences).map((sequence) => [sequence.id, sequence.heading ?? ""]),
  );
}

/** The mismatches between the titles of the page's texts and the sequence diagrams of the specification. */
export function sequenceTitleErrors(
  groups: Omit<FlowGroup, "states" | "unreadStates">[],
  titles: Record<string, string> | undefined,
  where: string,
): string[] {
  const ids = groups.flatMap((group) => group.sequences.map((sequence) => sequence.id));
  const specified = [...ids, ...groups.flatMap((group) => group.unreadSequences.map((sequence) => sequence.id))];
  const written = Object.keys(titles ?? {});
  return [
    ...ids.filter((id) => !written.includes(id)).map((id) => `${where} sequences: no title for ${id}`),
    ...written
      .filter((id) => !specified.includes(id))
      .map((id) => `${where} sequences: ${id} is not in the specification`),
  ];
}

/** The group's sequence diagrams with the titles of the page's texts, their envelopes opening the page's tables. */
export function groupSequences(
  group: Omit<FlowGroup, "states" | "unreadStates">,
  titles: Record<string, string> | undefined,
  tables: ByteTable[],
): PageSequence[] {
  return group.sequences.map((sequence) => ({
    id: sequence.id,
    title: titles?.[sequence.id] ?? "",
    at: sequence.at,
    participants: sequence.diagram.participants,
    boxes: sequence.diagram.boxes,
    nodes: sequence.diagram.nodes.map((node) => pageNode(node, tables)),
  }));
}

function pageNode(node: SequenceNode, tables: ByteTable[]): PageNode {
  if (node.kind === "block") {
    return {
      ...node,
      branches: node.branches.map((branch) => ({
        label: branch.label,
        nodes: branch.nodes.map((child) => pageNode(child, tables)),
      })),
    };
  }
  if (node.kind === "note") return node;
  const opens = openedTable(node.text, tables);
  const state = statedState(node.text);
  return { ...node, ...(opens === undefined ? {} : { opens }), ...(state === undefined ? {} : { state }) };
}

/**
 * The table a message opens: the one table whose title in the specification is the message's text, the text before
 * its last parenthesis (`認証開始 (AuthenticateStart)` → `認証開始`), or the text in it (`AuthenticateStart`). None when
 * no table or more than one has such a title.
 */
export function openedTable(text: string, tables: Pick<ByteTable, "id" | "title">[]): string | undefined {
  const parenthesized = /^(.*?)\s*\(([^()]*)\)$/.exec(text.trim());
  const names = [text.trim(), ...(parenthesized ? [parenthesized[1] ?? "", parenthesized[2] ?? ""] : [])].filter(
    (name) => name !== "",
  );
  const matched = tables.filter((table) => names.includes(table.title));
  return matched.length === 1 ? matched[0]?.id : undefined;
}

/** The state a message says it puts its sender in: `<state>` of `状態を<state>にする` or `状態を<state>に戻す`. */
export function statedState(text: string): string | undefined {
  return /状態を([^、。\s]+?)に(?:する|戻す)/.exec(text)?.[1];
}

/**
 * The sequence with its messages opening the sections `opened` names (keyed by the message's name, matched as
 * `openedTable` matches a table's title), and the names no message of the sequence has.
 */
export function openingSections(
  sequence: PageSequence,
  opened: Record<string, string>,
): { sequence: PageSequence; unmatched: string[] } {
  const named = Object.entries(opened).map(([title, id]) => ({ id, title }));
  const matched = new Set<string>();
  const open = (node: PageNode): PageNode => {
    if (node.kind === "block") {
      return { ...node, branches: node.branches.map((branch) => ({ ...branch, nodes: branch.nodes.map(open) })) };
    }
    if (node.kind === "note") return node;
    const id = openedTable(node.text, named);
    if (id === undefined) return node;
    matched.add(id);
    return { ...node, opens: id };
  };
  return {
    sequence: { ...sequence, nodes: sequence.nodes.map(open) },
    unmatched: named.filter(({ id }) => !matched.has(id)).map(({ title }) => title),
  };
}

/**
 * The group's sequence diagrams as groupSequences makes them, with the messages `opens` names (keyed by the diagram's
 * id) opening the tables it says, and the messages it names that a diagram does not have.
 */
export function openedSequences(
  group: Omit<FlowGroup, "states" | "unreadStates">,
  titles: Record<string, string> | undefined,
  tables: ByteTable[],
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
