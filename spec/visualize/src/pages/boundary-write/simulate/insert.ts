import { ruleRef } from "../../boundary-operate/simulate/read-rules";
import { visits } from "../../operate/simulate/trace";
import { type Conditions, OFFSET, type Row, VALUES } from "../server";
import { firstValue, formulaOf, nextCounter } from "./counter";
import type { Trace } from "./trace";

const rulesOf = (...texts: string[]) => texts.map(ruleRef);
const path = () => visits("statement", "access");

export const rowText = ({ id, a }: Row): string => `(id = ${id}, a = ${a})`;

/** Reserves as many values as the statement has rows, and moves the counter past them. */
function reserve(trace: Trace, { increment }: Conditions, wanted: number, id?: number): void {
  const { counter } = trace.server;
  const first = firstValue(counter, OFFSET, increment);
  const next = nextCounter(first.value, OFFSET, increment, wanted);
  const { expression, result } = formulaOf(first.value, OFFSET, increment, wanted);
  const operation = "AUTO_INCREMENT の値を予約する";
  trace.set({
    counter: next.value,
    reserved: { values: Array.from({ length: wanted }, (_, at) => first.value + at * increment), used: 0 },
  });
  trace.setOpened({ reservedWith: { offset: OFFSET, increment } });
  trace.show({
    path: path(),
    text: `${operation}: 最初の値 ${first.value}、予約した数 ${wanted}`,
    note: [
      `この行は、id ${id === 0 ? "に 0 を指定している" : "を指定していない"}ので、エグゼキュータが、行を挿入する前に値の予約を要求する。`,
      `欲しい数は、VALUES の行の数の ${wanted}。`,
      `ストレージエンジンは、テーブルのミューテックスを持って、カウンタの値 ${counter} から最初の値 ${first.value} を決め、カウンタを ${next.value} に進める。`,
      `次のカウンタ = ${expression} = ${result}`,
    ].join(""),
    rules: rulesOf(
      `operations/rows.${operation}`,
      "request-reservation",
      "requested-count/rows.1",
      "reserve-under-mutex",
      `first-value/${first.part}`,
      "next-counter",
      `next-counter-at-maximum/${next.part}`,
    ),
    request: {
      by: "executor",
      name: operation,
      takes: `増分 ${increment}、開始値 ${OFFSET}、欲しい数 ${wanted}`,
      gives: { text: `最初の値 ${first.value}、予約した数 ${wanted}` },
    },
    focus: ["reserved", "counter", "reservedWith"],
  });
}

/** What the storage engine does with the counter after it has inserted a row with an explicit value. */
function advance(trace: Trace, id: number): { text: string; rules: string[] } {
  const { counter } = trace.server;
  const { reservedWith } = trace.opened;
  const { offset, increment } = reservedWith ?? { offset: 0, increment: 1 };
  const { expression, result } = formulaOf(id, offset, increment, 1);
  const isAhead = result > counter;
  if (isAhead) trace.set({ counter: result });
  const used =
    reservedWith === undefined
      ? "この開いたテーブルではまだ予約していないので、開始値 0 と増分 1 を使う"
      : `この開いたテーブルで最後に予約したときの、開始値 ${offset} と増分 ${increment} を使う`;
  const found = isAhead ? `より大きいので、カウンタを ${result} に進める` : "より大きくないので、カウンタを進めない";
  return {
    text: `id に ${id} を明示した行なので、挿入が成功した後に、ストレージエンジンがカウンタの候補を計算する。${used}。候補 = ${expression} = ${result}。候補がカウンタの値 ${counter} ${found}。`,
    rules: [
      `explicit-value-parameters/rows.${reservedWith === undefined ? 2 : 1}`,
      `advance-by-explicit-value/${isAhead ? "cases.2" : "otherwise"}`,
      "next-counter",
    ],
  };
}

/** Inserts one row. Returns whether the storage engine wrote it. */
function insertRow(trace: Trace, row: Row, isExplicit: boolean, isReservedBefore: boolean): boolean {
  const operation = "行を挿入する";
  const isFirst = trace.server.transaction.state !== "進行中";
  const isDuplicate = trace.server.records.some(({ id }) => id === row.id);
  if (isFirst) trace.setTransaction({ state: "進行中" });
  trace.set({ rowBuffer: { row } });
  const started = isFirst
    ? "ステートメントが最初にテーブルを書くので、ストレージエンジンは、トランザクションを始める。"
    : "";
  const taken = isReservedBefore ? `予約した値が残っているので、予約を要求せず、id に ${row.id} を書く。` : "";
  if (isDuplicate) {
    trace.setTransaction({ locks: [...trace.server.transaction.locks, row.id] });
    trace.show({
      path: path(),
      text: `${operation}: 重複キーのエラーを返す`,
      note: `${started}ストレージエンジンは、挿入の前に重複を検査する。id = ${row.id} のレコードが既にあるので、このレコードに共有の行ロックを取る。行は書かずに、重複キーのエラーをエグゼキュータに返す。`,
      rules: rulesOf(`operations/rows.${operation}`, ...(isFirst ? ["start-transaction"] : []), "return-error"),
      request: {
        by: "executor",
        name: operation,
        takes: `行 ${rowText(row)}`,
        gives: { text: "重複キー", isEnd: true },
      },
      read: [row.id],
      focus: ["rowBuffer", "transaction"],
    });
    return false;
  }
  trace.set({ records: [...trace.server.records, row].sort((one, other) => one.id - other.id) });
  const advanced = isExplicit ? advance(trace, row.id) : undefined;
  trace.show({
    path: path(),
    text: `${operation}: ${rowText(row)}`,
    note: `${taken}${started}ストレージエンジンは、行を行形式からレコード形式に変換して、テーブル本体に書く。${advanced?.text ?? ""}`,
    rules: rulesOf(
      `operations/rows.${operation}`,
      ...(isReservedBefore ? ["request-reservation"] : []),
      ...(isFirst ? ["start-transaction"] : []),
      "convert-row/rows.挿入・更新",
      ...(advanced?.rules ?? []),
    ),
    request: { by: "executor", name: operation, takes: `行 ${rowText(row)}`, gives: { text: "なし" } },
    written: [row.id],
    focus: [
      "rowBuffer",
      ...(isReservedBefore ? ["reserved" as const] : []),
      ...(isFirst ? ["transaction" as const] : []),
      ...(isExplicit ? ["counter" as const] : []),
    ],
  });
  return true;
}

/** The rows of the INSERT, one after the other. Returns whether every row was written. */
export function insert(trace: Trace, conditions: Conditions): boolean {
  const values = VALUES[conditions.statement];
  for (const { id, a } of values) {
    const isExplicit = id !== undefined && id !== 0;
    const { reserved } = trace.server;
    const isLeft = reserved.used < reserved.values.length;
    if (!isExplicit && !isLeft) reserve(trace, conditions, values.length, id);
    const taken = trace.server.reserved;
    const row = { id: isExplicit ? id : taken.values[taken.used], a };
    if (!isExplicit) trace.set({ reserved: { ...taken, used: taken.used + 1 } });
    if (!insertRow(trace, row, isExplicit, !isExplicit && isLeft)) return false;
  }
  return true;
}
