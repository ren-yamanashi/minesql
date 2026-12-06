import { JSDOM } from "jsdom";
import { loadMermaid } from "./flowchart.ts";

export interface Participant {
  id: string;
  /** The alias the diagram shows (`participant C as クライアント`), else the id. */
  name: string;
}

/** A `box` of the diagram: participants written one after another, drawn in a frame. */
export interface ParticipantBox {
  name: string;
  participants: string[];
}

/** A message from one participant to another (or to itself). */
export interface SequenceMessage {
  kind: "message";
  from: string;
  to: string;
  text: string;
  /** Drawn with a dotted line (`-->>`), as a reply. */
  reply: boolean;
}

/** A `Note` over, left of or right of participants. */
export interface SequenceNote {
  kind: "note";
  /** The participants the note is over: one, or the two ends of a span. */
  over: string[];
  text: string;
}

export type SequenceStep = SequenceMessage | SequenceNote;

/**
 * A block of the diagram (`loop`, `opt`, `alt`, `par`, `critical`, `break`, `rect`) with its branches: one branch,
 * or one for each `else` / `and` / `option`.
 */
export interface SequenceBlock {
  kind: "block";
  block: string;
  branches: { label: string; nodes: SequenceNode[] }[];
}

export type SequenceNode = SequenceStep | SequenceBlock;

export interface SequenceDiagram {
  participants: Participant[];
  boxes: ParticipantBox[];
  nodes: SequenceNode[];
}

/** The entries of mermaid's sequence database that are read (mermaid does not export its type). */
export interface SequenceEntry {
  type?: number;
  from?: string;
  to?: string;
  message: unknown;
}

interface SequenceDb {
  getActorKeys(): string[];
  getActors(): Map<string, { description: string }>;
  getBoxes(): { name?: string; actorKeys: string[] }[];
  getMessages(): SequenceEntry[];
}

// mermaid's LINETYPE (diagrams/sequence/sequenceDb.ts).
const note = 2;
const starts: Record<number, string> = {
  10: "loop",
  12: "alt",
  15: "opt",
  19: "par",
  22: "rect",
  27: "critical",
  30: "break",
  32: "par",
};
const branchesNext = new Set([13, 20, 28]);
const ends = new Set([11, 14, 16, 21, 23, 29, 31]);
const dotted = new Set([1, 4, 6, 25, 34, 51, 52, 53, 54, 55, 56, 57, 58]);

let queue: Promise<unknown> = Promise.resolve();
let lent: JSDOM | undefined;

/** The participants, boxes, and the messages and notes in their blocks of a mermaid sequence diagram. */
export function parseSequenceDiagram(source: string): Promise<SequenceDiagram> {
  const parsed = queue.then(async () => {
    const db = await sequenceDb(source);
    const names = db.getActors();
    return {
      participants: db.getActorKeys().map((id) => ({ id, name: names.get(id)?.description || id })),
      boxes: db.getBoxes().map((box) => ({ name: box.name ?? "", participants: [...box.actorKeys] })),
      nodes: nestEntries(db.getMessages()),
    };
  });
  queue = parsed.catch(() => undefined);
  return parsed;
}

// mermaid reads the color of a `box` line with the window's CSS.supports, so the parse needs a window as the import
// does (extract/flowchart.ts). It is lent for one parse at a time, and taken back before the next one starts.
async function sequenceDb(source: string): Promise<SequenceDb> {
  const mermaid = await loadMermaid();
  lent ??= new JSDOM("");
  const global = globalThis as { window?: unknown };
  global.window = lent.window;
  try {
    await mermaid.parse(source);
    const diagram = await mermaid.mermaidAPI.getDiagramFromText(source);
    if (diagram.type !== "sequence") throw new Error(`not a sequence diagram: ${diagram.type}`);
    return diagram.db as unknown as SequenceDb;
  } finally {
    delete global.window;
  }
}

/** The entries of mermaid's sequence database, in the order written, as steps nested in their blocks. */
export function nestEntries(entries: SequenceEntry[]): SequenceNode[] {
  const root: SequenceNode[] = [];
  const open: { block: SequenceBlock; nodes: SequenceNode[] }[] = [];
  const here = () => open.at(-1)?.nodes ?? root;
  for (const entry of entries) {
    const type = entry.type ?? -1;
    const text = typeof entry.message === "string" ? entry.message : "";
    const blockKind = starts[type];
    if (blockKind) {
      const nodes: SequenceNode[] = [];
      const block: SequenceBlock = { kind: "block", block: blockKind, branches: [{ label: text, nodes }] };
      here().push(block);
      open.push({ block, nodes });
    } else if (branchesNext.has(type)) {
      const current = open.at(-1);
      if (!current) throw new Error(`a branch "${text}" outside a block`);
      const nodes: SequenceNode[] = [];
      current.block.branches.push({ label: text, nodes });
      current.nodes = nodes;
    } else if (ends.has(type)) {
      if (!open.pop()) throw new Error("an end outside a block");
    } else if (type === note && entry.from && entry.to) {
      here().push({ kind: "note", over: [...new Set([entry.from, entry.to])], text });
    } else if (entry.from && entry.to) {
      here().push({ kind: "message", from: entry.from, to: entry.to, text, reply: dotted.has(type) });
    }
  }
  if (open.length > 0) throw new Error("a block without its end");
  return root;
}
