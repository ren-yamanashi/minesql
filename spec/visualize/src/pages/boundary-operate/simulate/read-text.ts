import {
  CACHE_ROWS,
  type Conditions,
  endsOf,
  FILL_FROM,
  getsBuffer,
  type IndexRecord,
  meets,
  type Table,
} from "../server";
import { isPrefetching, type Reading } from "./read";

export const recordText = ({ a, b }: IndexRecord): string => `a = ${a}、b = ${b}`;

/** The key of the end of the range, in the direction of the scan. */
export function endText(conditions: Conditions): string {
  const { low, high } = endsOf(conditions);
  return `a = ${conditions.isBackward ? low : high}`;
}

export const placeName = (conditions: Conditions): string =>
  getsBuffer(conditions) ? "レコードバッファ" : `${CACHE_ROWS} 行分のキャッシュ`;

function stopText(conditions: Conditions, { records }: Table, { read, stop, isFilling, row }: Reading): string {
  const last = read.at(-1);
  const record = last === undefined ? "" : `a = ${records[last].a} のレコード`;
  const then = row === undefined ? "行を返さない" : isFilling ? "溜めるのを止める" : "読むのを止める";
  if (stop === "edge") return `インデックスの端に着き、${then}`;
  if (stop === "mismatch") return `${record}は探したキーと一致しないので、${then}`;
  return `${record}は範囲の終わり (${endText(conditions)}) を越えているので、${then}`;
}

/** Why the call prefetches, where it is the first to, or why it does not. */
function prefetchText(conditions: Conditions, moves: number, { isFilling }: Reading): string[] {
  if (conditions.isLocking)
    return ["ロック読み取りなので、続く行を先読みしない (更新と削除が、開いたテーブルのカーソルの位置を使うため)"];
  if (isFilling && moves === 0)
    return [
      getsBuffer(conditions)
        ? "レコードバッファを渡されているので、この呼び出しから先読みする"
        : "「一致」で探すので、この呼び出しから先読みする",
    ];
  if (isFilling && !isPrefetching(conditions, moves - 1))
    return [`位置を決めた後の ${moves} 回目の呼び出しなので、先読みを始める`];
  if (isFilling) return [];
  const from = `位置を決めた後の ${FILL_FROM} 回目の呼び出しから`;
  return [moves === 0 ? `先読みするのは、${from}` : `位置を決めた後の ${moves} 回目の呼び出しなので、まだ先読みしない`];
}

/** The records that the storage engine passes over since they do not meet the condition. */
function skippedOf({ hasCondition }: Conditions, { records }: Table, { read, stop }: Reading): readonly number[] {
  if (!hasCondition) return [];
  const checked = stop === "mismatch" || stop === "range-end" ? read.slice(0, -1) : read;
  return checked.filter((at) => !meets(records[at]));
}

/** With an index condition, the row that the call returns is stored as well, and returned out of the stored rows. */
function storedText(conditions: Conditions, { stored }: Reading): string[] {
  if (stored.length === 0) return [];
  const place = placeName(conditions);
  return conditions.hasCondition
    ? [`${place}に、条件に合う ${stored.length + 1} 行を溜め、そのうち最初の 1 行を返す`]
    : [`返す行に続く ${stored.length} 行は、${place}に溜める`];
}

/** What the storage engine does in a call that reads the B+Tree. */
export function readingText(conditions: Conditions, table: Table, moves: number, reading: Reading): string[] {
  const { read, stop } = reading;
  const skipped = skippedOf(conditions, table, reading).map((at) => `(${recordText(table.records[at])})`);
  const goesOn = moves > 0 && isPrefetching(conditions, moves - 1);
  return [
    ...(goesOn ? ["溜めた行がもう無いので、カーソルの位置から読む"] : []),
    ...prefetchText(conditions, moves, reading),
    ...(read.length > 0 ? [`B+Tree のレコードを ${read.length} 件読む`] : []),
    ...(skipped.length > 0 ? [`インデックス条件に合わない ${skipped.join(" と ")} は飛ばす`] : []),
    ...storedText(conditions, reading),
    ...(stop === undefined ? [] : [stopText(conditions, table, reading)]),
  ];
}
