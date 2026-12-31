import { useState } from "react";
import { classOf, isAt } from "./class-of";
import { BLOCK, LIMIT } from "./scale";
import { entryText, isOfIndex, isRebuild, type RowLogRecord, type Server } from "./server";
import { contentsOf } from "./simulate/record-contents";
import type { Focus } from "./simulate/trace";
import "./row-log-view.css";

const CLASSES = {
  挿入: "is-insert",
  削除: "is-delete",
  "挿入 (作り直し)": "is-insert",
  "更新 (作り直し)": "is-update",
  "削除 (作り直し)": "is-delete",
} as const;

/** What the picture says of a record, without the name of the kind of the DDL, and its transaction ID. */
function textOf(record: RowLogRecord): { text: string; by?: number } {
  if (isOfIndex(record)) return { text: `${record.kind} ${entryText(record)}`, by: record.by };
  if (record.kind === "削除 (作り直し)") {
    const { key, value, by } = record.oldKey;
    return { text: `削除 ${value === undefined ? `id ${key}` : entryText({ key, value })}`, by };
  }
  const { key, value, by } = record.row;
  if (record.kind === "挿入 (作り直し)") return { text: `挿入 id ${key}、c ${value}`, by };
  const { oldKey } = record;
  const old = oldKey?.value === undefined ? "" : `、前 ${entryText({ key: oldKey.key, value: oldKey.value })}`;
  return { text: `更新 id ${key}、c ${value}${old}`, by };
}

type RecordsProps = {
  records: readonly RowLogRecord[];
  /** The position of the first record in the whole row log. */
  from: number;
  chosen: number;
  onChoose: (at: number) => void;
  isApplied?: boolean;
};

function Records({ records, from, chosen, onChoose, isApplied }: RecordsProps) {
  return records.map((record, at) => {
    const { text, by } = textOf(record);
    return (
      // The records of a block are only added at its end
      <button
        key={at}
        type="button"
        aria-pressed={from + at === chosen}
        className={classOf(CLASSES[record.kind], isApplied && "is-gone")}
        onClick={() => onChoose(from + at)}
      >
        {text}
        {by !== undefined && <small> {by}</small>}
      </button>
    );
  });
}

function Contents({ record }: { record: RowLogRecord | undefined }) {
  if (record === undefined) return <p className="is-none">記録は無い</p>;
  const fields = contentsOf(record);
  return (
    <table>
      <thead>
        <tr>
          <th>欄</th>
          <th>大きさ (バイト)</th>
          <th>値</th>
        </tr>
      </thead>
      <tbody>
        {fields.map(({ name, size, value }) => (
          <tr key={name}>
            <td>{name}</td>
            <td>{size}</td>
            <td>{value}</td>
          </tr>
        ))}
        <tr>
          <td>合計</td>
          <td>{fields.reduce((sum, { size }) => sum + size, 0)}</td>
          <td />
        </tr>
      </tbody>
    </table>
  );
}

const NOTES = {
  index: "挿入の記録には、行を変えたトランザクションの ID も書く",
  rebuild: "小さい数字は、挿入と更新では変更後の行の、削除では変更前の行のトランザクション ID",
} as const;

/** The row log, whose records the reader can choose to see their bytes. The last record is on show until then. */
export function RowLogView({ server, focus }: { server: Server; focus: Focus }) {
  const [asked, setAsked] = useState<number>();
  const { rowLog, index, statement } = server;
  if (rowLog === undefined)
    return (
      <section className="ddl-inplace-row-log">
        <h3>行ログ</h3>
        <p className="is-none">割り当てていない</p>
      </section>
    );
  const { blocks, applied, memory, hasError } = rowLog;
  const all = [...blocks.flat(), ...memory];
  const chosen = asked !== undefined && asked < all.length ? asked : all.length - 1;
  const hasReached = hasError || index?.isCorrupted;
  return (
    <section className="ddl-inplace-row-log">
      <h3>
        行ログ <small>{NOTES[isRebuild(statement) ? "rebuild" : "index"]}</small>
      </h3>
      <div className="ddl-inplace-blocks">
        <div className={classOf("ddl-inplace-block", isAt(focus, "memory") && "is-focused")}>
          <strong>メモリのブロック</strong>
          <small>
            {memory.length} / {BLOCK} 件
          </small>
          <Records records={memory} from={blocks.length * BLOCK} chosen={chosen} onChoose={setAsked} />
        </div>
        <div className={classOf("ddl-inplace-file", isAt(focus, "file") && "is-focused")}>
          <strong>一時ファイル</strong>
          <small>
            {hasReached ? "上限に達した" : `ブロック ${LIMIT} つ分で上限に達する`}
            {hasError && "。行ログにエラーがある"}
          </small>
          <div>
            {Array.from({ length: LIMIT }, (_, at) => (
              <div key={at} className={classOf("ddl-inplace-block", blocks[at] === undefined && "is-rest")}>
                <Records
                  records={blocks[at] ?? []}
                  from={at * BLOCK}
                  chosen={chosen}
                  onChoose={setAsked}
                  isApplied={at < applied}
                />
              </div>
            ))}
          </div>
        </div>
      </div>
      <h3>
        記録の中身 <small>上の記録を押すと、その記録に変わる</small>
      </h3>
      <Contents record={all[chosen]} />
    </section>
  );
}
