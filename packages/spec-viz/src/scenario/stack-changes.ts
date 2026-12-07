import type { StackBlock } from "../../extract/scenario-stack.ts";

/** What a step did to a stack: the blocks it popped (from the top down), and the places of the blocks it pushed and changed. */
export interface StackChanges {
  popped: StackBlock[];
  pushed: number[];
  changed: number[];
}

/** The changes from the stack `before` to the stack `after`, place by place from the bottom. */
export function stackChanges(before: StackBlock[], after: StackBlock[]): StackChanges {
  const kept = Math.min(before.length, after.length);
  const same = (a: StackBlock | undefined, b: StackBlock | undefined) =>
    a?.label === b?.label && a?.status === b?.status;
  return {
    popped: before.slice(kept).reverse(),
    pushed: after.map((_, index) => index).filter((index) => index >= kept),
    changed: after.map((_, index) => index).filter((index) => index < kept && !same(before[index], after[index])),
  };
}
