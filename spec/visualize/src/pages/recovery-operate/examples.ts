import type { TransactionId } from "./scale";
import { type ForceLevel, type PageId, type RowId, type Server, type Setting, startServer } from "./server";
import { after, type Operation } from "./simulate/run";

/** The name is what the operations are called together where there is more than one. */
export type Example = { title: string; server: Server; operations: readonly Operation[]; name?: string };

const change = (by: TransactionId, row: RowId): Operation => ({ kind: "change", by, row });
const commit = (by: TransactionId): Operation => ({ kind: "commit", by });
const write = (page: PageId): Operation => ({ kind: "write", page });
const shutdown = (setting: Setting): Operation => ({ kind: "shutdown", setting });
const sync: Operation = { kind: "sync", upTo: "all" };
const syncOne: Operation = { kind: "sync", upTo: "one" };
const crash: Operation = { kind: "crash" };
const start: Operation = { kind: "start", force: 0, isReadOnly: false };
const readOnlyStart: Operation = { kind: "start", force: 0, isReadOnly: true };
const forcedStart = (force: ForceLevel): Operation => ({ kind: "start", force, isReadOnly: false });
const rollback: Operation = { kind: "rollback" };

const from = (...operations: Operation[]): Server => after(startServer(), operations);

/** T1 is committed and T2 is not, the data files have the change of neither, and the redo log has those of both. */
const crashed = [change(1, 10), commit(1), change(2, 30), sync, crash];

/** T2 is restored by a startup and not rolled back yet, and the undo log of T1 is in the History List. */
const restored = [...crashed, start];

/** As many changes as one transaction can make. */
const many = [change(1, 10), change(1, 20), change(1, 10), change(1, 20)];

export const examples: readonly Example[] = [
  {
    title: "コミットした変更は残り、していない変更は消える",
    server: from(change(1, 10), commit(1), change(2, 30), sync, crash),
    operations: [start, rollback],
    name: "起動してから、トランザクションを 1 つ戻す",
  },
  {
    title: "コミットの同期の前にクラッシュした",
    server: from(change(1, 10), sync, commit(1), crash),
    operations: [start],
  },
  {
    title: "コミットを区切りまで読めない",
    server: from(change(1, 10), sync, commit(1), syncOne, syncOne, crash),
    operations: [start],
  },
  {
    title: "データファイルに先に届いた変更を戻す",
    server: from(change(1, 10), write("page4"), crash, start),
    operations: [rollback],
  },
  {
    title: "もうページに入っている変更を適用しない",
    server: from(change(1, 10), change(1, 20), write("page4"), change(1, 10), commit(1), sync, crash),
    operations: [start],
  },
  {
    title: "破損したページをコピーで直す",
    server: from(change(1, 10), change(1, 20), commit(1), sync, { kind: "crash-in-write", page: "page4" }),
    operations: [start],
  },
  {
    title: "ハッシュの上限を超える量の redo ログを適用する",
    server: from(...many, commit(1), change(2, 30), change(2, 40), commit(2), sync, crash),
    operations: [start],
  },
  { title: "正常終了 (設定 1) の後に起動する", server: from(...restored, shutdown(1)), operations: [start] },
  {
    title: "正常終了 (設定 2) の後に起動する",
    server: from(change(1, 10), commit(1), shutdown(2)),
    operations: [start],
  },
  { title: "正常終了 (設定 0) で仕事を残さない", server: from(...restored), operations: [shutdown(0)] },
  {
    title: "リカバリを強制する段階 3 で起動する",
    server: from(...crashed),
    operations: [forcedStart(3), change(3, 40)],
    name: "リカバリを強制する段階 3 で起動してから、行を変更する",
  },
  {
    title: "リカバリを強制する段階 6 で起動する",
    server: from(...crashed),
    operations: [forcedStart(6)],
  },
  {
    title: "クラッシュの後に、読み取り専用で起動する",
    server: from(...crashed),
    operations: [readOnlyStart],
  },
  {
    title: "正常終了 (設定 1) の後に、読み取り専用で起動する",
    server: from(...restored, shutdown(1)),
    operations: [readOnlyStart, change(3, 40)],
    name: "読み取り専用で起動してから、行を変更する",
  },
];
