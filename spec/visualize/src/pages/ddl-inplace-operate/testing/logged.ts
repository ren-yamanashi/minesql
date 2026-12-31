import type { Statement } from "../server";

export type Version = { value: number; by: number };
/** What a record of the row log says, by the columns of the row, and by those of the old primary key. */
export type Logged = { kind: string; id: number; c?: number; by?: number; old?: { c: number; by: number } };

export const REBUILDS: readonly Statement[] = ["add column", "add column and unique index", "change primary key"];
export const UNIQUE: readonly Statement[] = ["add unique index", "add column and unique index"];
export const hasTwice = (values: readonly (string | number)[]): boolean => new Set(values).size < values.length;

/** Rules `row-log-records` and `old-primary-key`. */
export function recordsOf(
  statement: Statement,
  id: number,
  old: Version | undefined,
  now: Version | undefined,
): Logged[] {
  if (!REBUILDS.includes(statement)) {
    const deleted = old === undefined ? [] : [{ kind: "削除", id, c: old.value }];
    return now === undefined ? deleted : [...deleted, { kind: "挿入", id, c: now.value }];
  }
  const before = old !== undefined && statement === "change primary key" && { c: old.value, by: old.by };
  if (now === undefined) return [{ kind: "削除 (作り直し)", id, by: old?.by, ...(before && { c: before.c }) }];
  const row = { id, c: now.value, by: now.by };
  if (old === undefined) return [{ kind: "挿入 (作り直し)", ...row }];
  return [{ kind: "更新 (作り直し)", ...row, ...(before && { old: before }) }];
}
