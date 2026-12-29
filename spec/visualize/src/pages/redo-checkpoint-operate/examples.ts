import { after, type Operation } from "./simulate/run";
import { type Space, startSpace } from "./space";

export type Example = { title: string; space: Space; operation: Operation };

const times = (count: number, operation: Operation): Operation[] => Array.from({ length: count }, () => operation);
const from = (...operations: Operation[]): Space => after(startSpace(), operations);

/** The changes after which the thread of the next one waits, when no page is written. */
const FULL = 11;

export const examples: readonly Example[] = [
  {
    title: "ページを書き出さないので、チェックポイントが進まない",
    space: from(...times(3, "change"), "checkpointer"),
    operation: "checkpointer",
  },
  {
    title: "ページを書き出した後に、チェックポイントが進む",
    space: from(...times(5, "change"), ...times(3, "cleaner"), "checkpointer"),
    operation: "checkpointer",
  },
  { title: "空きが尽きて、新しい変更が待つ", space: from(...times(FULL - 1, "change")), operation: "change" },
  {
    title: "チェックポイントのスレッドが、同期の書き出しを要求する",
    space: from(...times(FULL, "change")),
    operation: "checkpointer",
  },
  {
    title: "ページクリーナーが、同期フラッシュを行う",
    space: from(...times(FULL, "change"), "checkpointer"),
    operation: "cleaner",
  },
  {
    title: "使い終えたファイルを、予備のファイルにする",
    space: from(...times(10, "change"), ...times(5, "cleaner"), ...times(2, "checkpointer"), ...times(2, "change")),
    operation: "change",
  },
];
