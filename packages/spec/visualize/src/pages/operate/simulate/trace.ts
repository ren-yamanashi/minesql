import type { RuleRef } from "../model-text";
import type { Key, Tree, TreeNode } from "../tree";

export type Answer = "yes" | "no";
export type Visit = { flow: string; step: string; answer?: Answer };

/** What the picture points at. */
export type Focus = {
  nodes?: string[];
  records?: { node: string; keys: Key[] };
  /** The children whose pointers are followed. */
  via?: string[];
  position?: { node: string; index: number; label: string };
  cut?: { node: string; index: number };
  /** The ends of a range of keys. */
  bounds?: { node: string; index: number; label: string }[];
  /** The records counted so far, in as many nodes as they are in. */
  counted?: { node: string; keys: Key[] }[];
};

/** Stands for the whole tree where a latch names what it is on. */
export const TREE = "tree";

export type LatchMode = "S" | "SX" | "X";
/** `on` is the node of a page latch, or TREE. */
export type Latch = { on: string; mode: LatchMode };

/** Where a persistent cursor stands while it holds no latch: before the record with the key, on the page as it was. */
export type SavedPosition = { node: string; page: number; before: number; modified: number };

export type Frame = {
  tree: Tree;
  /** The latches the operation holds. */
  latches: readonly Latch[];
  level: number;
  /** The steps of the flows of the model that the frame stands for. The last one names it unless `text` does. */
  path: Visit[];
  text?: string;
  note?: string;
  rules?: RuleRef[];
  /** Set where the frame is the first to work in the mode, which the page then explains. */
  changeMode?: "optimistic" | "pessimistic";
  /** Set where another operation changes the tree, and not the one shown. */
  isByOther?: boolean;
  focus?: Focus;
  /** The keys a scan has returned so far. */
  output?: readonly number[];
  saved?: SavedPosition;
  /** What the operation returns, on its last frame. */
  result?: string;
};

export type FrameInput = Omit<Frame, "tree" | "latches" | "level" | "path" | "output" | "saved"> & {
  level?: number;
  path?: Visit[];
};

/** Reads "fits:yes" as the step `fits` answered with yes. */
export function visits(flow: string, ...steps: string[]): Visit[] {
  return steps.map((text) => {
    const [step, answer] = text.split(":");
    return answer === undefined ? { flow, step } : { flow, step, answer: answer === "yes" ? "yes" : "no" };
  });
}

function isSame(a: TreeNode, b: TreeNode | undefined): boolean {
  return (
    a.records === b?.records &&
    a.next === b.next &&
    a.level === b.level &&
    a.lastInsert === b.lastInsert &&
    a.holes === b.holes
  );
}

/** The tree an operation works on, and the frames it has shown. */
export class Trace {
  readonly frames: Frame[] = [];
  tree: Tree;
  latches: readonly Latch[] = [];
  output?: readonly number[];
  saved?: SavedPosition;

  constructor(tree: Tree) {
    this.tree = tree;
    this.shown = tree;
  }

  private shown: Tree;

  take(on: string, mode: LatchMode): void {
    if (this.latches.some((latch) => latch.on === on && latch.mode === mode)) return;
    this.latches = [...this.latches.filter((latch) => latch.on !== on), { on, mode }];
  }

  release(...ons: string[]): void {
    this.latches = this.latches.filter((latch) => !ons.includes(latch.on));
  }

  show({ level = 0, path = [], ...frame }: FrameInput): void {
    this.latchChanges();
    this.shown = this.tree;
    const { tree, latches, output, saved } = this;
    this.frames.push({ ...frame, level, path, tree, latches, output, saved });
  }

  /** A split or a merge also changes new nodes and nodes beside the route, and latches them as it gets there. */
  private latchChanges(): void {
    if (this.tree === this.shown) return;
    const gone = this.latches.filter(({ on }) => on !== TREE && !this.tree.nodes.some((node) => node.id === on));
    if (gone.length > 0) this.release(...gone.map(({ on }) => on));
    if (!this.latches.some(({ on, mode }) => on === TREE && mode === "SX")) return;
    for (const node of this.tree.nodes) {
      const before = this.shown.nodes.find(({ id }) => id === node.id);
      if (!isSame(node, before)) this.take(node.id, "X");
    }
  }
}
