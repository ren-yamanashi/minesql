import { ruleRef } from "../../boundary-operate/simulate/read-rules";
import { visits } from "../../operate/simulate/trace";
import { ADDED, type Conditions, RANGE, type Row, type TableRecord } from "../server";
import { rowText } from "./insert";
import type { Focus, Trace } from "./trace";

const rulesOf = (...texts: string[]) => texts.map(ruleRef);
const strip = ({ id, a }: TableRecord): Row => ({ id, a });
const END = `id = ${RANGE.high}`;

type Asked = { name: string; takes: string; gives: string; isEnd?: boolean };
type Shown = { note: string; rules: string[]; focus: Focus[]; read?: number[]; written?: number[] };

function show(trace: Trace, { name, takes, gives, isEnd }: Asked, shown: Shown, title?: string): void {
  const { note, rules, ...marks } = shown;
  trace.show({
    path: visits("statement", "access", ...(marks.read !== undefined && !isEnd ? ["return-row"] : [])),
    text: title ?? name,
    note,
    rules: rulesOf(`operations/rows.${name}`, ...rules),
    request: { by: "executor", name, takes, gives: { text: gives, isEnd } },
    ...marks,
  });
}

function prepareScan(trace: Trace): void {
  show(
    trace,
    { name: "使うインデックスを決める", takes: "主キー (クラスタ化インデックス)", gives: "なし" },
    {
      note: "この後のキーで探す操作と次の行を読む操作は、クラスタ化インデックスを読む。",
      rules: [],
      focus: ["opened"],
    },
  );
  trace.setOpened({ rangeEnd: RANGE.high });
  show(
    trace,
    { name: "範囲の終わりを渡す", takes: `${END}、キーを含む、昇順`, gives: "なし" },
    {
      note: "エグゼキュータは、位置を決める操作を要求する前に、範囲の終わりを開いたテーブルに渡す。昇順の走査では、どの範囲でも渡す。",
      rules: ["give-range-end/cases.1"],
      focus: ["rangeEnd"],
    },
  );
}

/** Reads the next record with an exclusive row lock. Returns the row, or nothing where the scan ends. */
function read(trace: Trace, moves: number): TableRecord | undefined {
  const { records, transaction } = trace.server;
  const name = moves === 0 ? "キーで探す" : "次の行を読む";
  const takes = moves === 0 ? `id = ${RANGE.low}、「以上」` : "なし";
  const isFirst = transaction.state !== "進行中";
  const from = moves === 0 ? RANGE.low : (trace.opened.cursor ?? 0) + 1;
  const record = records.find(({ id }) => id >= from);
  if (record === undefined) throw new Error("the table has no record after the range");
  if (record.id > RANGE.high) {
    trace.setOpened({ cursor: undefined, isOver: true });
    show(
      trace,
      { name, takes, gives: "終わり", isEnd: true },
      {
        note: `ストレージエンジンは、id = ${record.id} のレコードを読む。ギャップロックを使うロック読み取り (REPEATABLE READ) で、クラスタ化インデックスを昇順に読んでいるので、範囲の終わり (${END}) を越えたこのレコードで読むのを止め、終わりを返す。範囲の終わりと同じキーの id = ${RANGE.high} のレコードを既に読んでいるので、このレコードにはロックを取らない。カーソルの位置は覚えない。`,
        rules: ["lock-past-range-end", "forget-cursor"],
        focus: ["rangeEnd", "cursor"],
        read: [record.id],
      },
      `${name}: 終わりを返す`,
    );
    return undefined;
  }
  trace.setTransaction({ state: "進行中", locks: [...transaction.locks, record.id] });
  trace.setOpened({ cursor: record.id });
  trace.set({ rowBuffer: { row: strip(record) } });
  show(
    trace,
    { name, takes, gives: `${rowText(record)} の行` },
    {
      note: [
        isFirst ? "ステートメントが最初にテーブルを読むので、ストレージエンジンは、トランザクションを始める。" : "",
        `ストレージエンジンは、id = ${record.id} のレコードを読み、排他の行ロックを取って、行を行形式で返す。`,
        "ロック読み取りなので、先読みしない。カーソルは、返した行のレコードにある。",
        `サーバーが、受け取った行の id = ${record.id} を範囲の終わり (${END}) と比べる。越えていない。`,
      ].join(""),
      rules: [
        ...(moves === 0 ? ["search-by-key-and-move", "search-mode/rows.以上"] : []),
        ...(isFirst ? ["start-transaction"] : []),
        "locking-read",
        "prefetch-reads",
        "convert-row/rows.走査と検索",
        "who-checks-range-end/otherwise",
      ],
      focus: ["rowBuffer", "cursor", "transaction"],
      read: [record.id],
    },
    `${name}: ${rowText(record)} の行が返る`,
  );
  return record;
}

function update(trace: Trace, record: TableRecord): void {
  const before = strip(record);
  const row = { ...before, a: before.a + ADDED };
  trace.set({
    rowBuffer: { row, before },
    records: trace.server.records.map((one) => (one.id === row.id ? row : one)),
  });
  show(
    trace,
    { name: "行を更新する", takes: `変更前の行 ${rowText(before)} と、変更後の行 ${rowText(row)}`, gives: "なし" },
    {
      note: `エグゼキュータは、読んだ行を変更前の行として控え、SET の a = a + ${ADDED} を評価した行を変更後の行にする。ストレージエンジンは、カーソルの位置のレコードを更新する。変更前と変更後の行を比べて、変わったカラムの a だけを書く。`,
      rules: ["write-at-cursor", "write-changed-columns", "convert-row/rows.挿入・更新"],
      focus: ["rowBuffer", "cursor"],
      written: [row.id],
    },
    `行を更新する: ${rowText(row)}`,
  );
}

function remove(trace: Trace, record: TableRecord): void {
  const row = strip(record);
  trace.set({
    rowBuffer: { row },
    records: trace.server.records.map((one) => (one.id === row.id ? { ...row, isDeleted: true } : one)),
  });
  show(
    trace,
    { name: "行を削除する", takes: `直前に読んだ行 ${rowText(row)}`, gives: "なし" },
    {
      note: "ストレージエンジンは、カーソルの位置のレコードを削除する。レコードには削除マークを付けるだけで、レコードの位置は動かない。",
      rules: ["write-at-cursor"],
      focus: ["rowBuffer", "cursor"],
      written: [row.id],
    },
    `行を削除する: ${rowText(row)}`,
  );
}

/** The UPDATE or the DELETE: a locking read of the range, with a change of each row that it returns. */
export function change(trace: Trace, { statement }: Conditions): void {
  prepareScan(trace);
  for (let moves = 0; ; moves += 1) {
    const record = read(trace, moves);
    if (record === undefined) break;
    if (statement === "update") update(trace, record);
    else remove(trace, record);
  }
  trace.setOpened({ rangeEnd: undefined });
  show(
    trace,
    { name: "インデックスの走査を終える", takes: "なし", gives: "なし" },
    {
      note: "エグゼキュータは、行を読み終えると、インデックスの走査を終える操作を要求する。範囲の終わりは、開いたテーブルから外れる。",
      rules: ["detach-range-end"],
      focus: ["rangeEnd"],
    },
  );
}
