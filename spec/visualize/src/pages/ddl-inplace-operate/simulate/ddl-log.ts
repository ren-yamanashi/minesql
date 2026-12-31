import { KINDS } from "../../ddl-log-operate/server";
import type { RuleRef } from "../../operate/model-text";
import { visits } from "../../operate/simulate/trace";
import type { DdlLogRecord } from "../server";
import type { FrameInput, Trace } from "./trace";

/** Starts the preparation with the transaction of the DDL, whose ID the index or the new table gets. */
export function startDdl(trace: Trace): number {
  const { nextId } = trace.server;
  trace.set({ ddlId: nextId, nextId: nextId + 1 });
  trace.show({
    path: visits("inplace", "instruct-prepare"),
    note: `テーブル t を使っているほかのトランザクションが終わるのを待ち、排他のメタデータロックの下で行う。DDL のトランザクションの ID は ${nextId}`,
    rules: [{ rule: "inplace-phases" }, { rule: "transaction-start" }],
  });
  return nextId;
}

/** Adds records with the IDs that follow. A record of a creation is one that the transaction of the DDL deletes. */
export function logDdl(trace: Trace, ...added: readonly Omit<DdlLogRecord, "id">[]): void {
  const { ddlLog } = trace.server;
  const last = ddlLog.at(-1)?.id ?? 0;
  trace.set({ ddlLog: [...ddlLog, ...added.map((record, at) => ({ ...record, id: last + at + 1 }))] });
}

/** Ends the transaction of the DDL: a commit keeps what it inserted, and a rollback what it deleted. */
export function endDdl(trace: Trace, isCommitted: boolean): void {
  const kept = trace.server.ddlLog.filter(({ state }) => state === (isCommitted ? "inserted" : "deleted"));
  trace.set({ ddlLog: kept.map((record) => ({ ...record, state: "left" })) });
}

/** Replays the records that are left, from the newest, each with what the caller makes of it. */
export function replay(trace: Trace, play: (record: DdlLogRecord) => Pick<FrameInput, "text" | "note">): void {
  trace.server.ddlLog.toReversed().forEach((record, at) => {
    const frame = play(record);
    trace.set({ ddlLog: trace.server.ddlLog.filter(({ id }) => id !== record.id) });
    const first: RuleRef[] = at === 0 ? [{ rule: "replay-after-commit" }, { rule: "replay-order" }] : [];
    trace.show({
      ...frame,
      rules: [
        ...first,
        { rule: "record-contents", part: `rows.${KINDS.indexOf(record.kind) + 1}` },
        ...(record.kind === "B+Tree の解放" ? [{ rule: "replay-free-tree" }] : []),
        { rule: "replay-one-by-one" },
      ],
      focus: { parts: ["ddl log"] },
    });
  });
}
