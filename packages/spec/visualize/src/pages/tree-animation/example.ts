import type { Key, Tree, TreeOp } from "./tree";

export type RuleRef = { rule: string; part?: string };

/** One change of the tree, and the steps of the flow it stands for. */
export type TreeStep = {
  flow: string;
  /** The level of the tree the flow works on: a split of the parent runs the same flow one level up. */
  level: number;
  /** The steps passed on the way here, which leave the tree as it is. */
  passes?: string[];
  step: string;
  ops: TreeOp[];
  /** Where the new record goes: right after the given record. */
  position?: { node: string; after: Key; label: string };
  /** Where the node is split: right before the given record, or at its end. */
  cut?: { node: string; before: Key | "end" };
  rules?: RuleRef[];
  note?: string;
  /** Why this step follows although the flow of the model has no edge to it. */
  gap?: string;
};

export type TreeExample = {
  id: string;
  title: string;
  summary: string;
  /** What the example assumes because the specification leaves it open. */
  premises: string[];
  initial: Tree;
  steps: TreeStep[];
};
