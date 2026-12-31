import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

type Props = {
  label: string;
  /** What changes the page. */
  change: string[];
  /** What reaches the redo log, or nothing when the change writes no redo log record. */
  redo?: string[];
  /** What the change does not write to the redo log, when it writes something else in its place. */
  skipped?: string;
  /** Whether the specification says that this change puts the page into the flush list. */
  hasFlushList?: boolean;
};

/** A change of a page, with what of it reaches the redo log and the flush list. */
function Change({ label, change, redo, skipped, hasFlushList = false }: Props) {
  return (
    <Picture width={214} height={hasFlushList ? 212 : 168} label={label}>
      <Box x={22} y={8} width={170} height={44} lines={change} kind="memory" isMarked />
      <Flow d="M107 52 V94" isStruck={redo === undefined} />
      {skipped !== undefined && <Label x={107} y={160} text={`${skipped}は書かない`} isMuted />}
      <Box
        x={14}
        y={98}
        width={186}
        height={44}
        lines={redo ?? ["redo ログレコードを書かない"]}
        kind={redo === undefined ? "off" : "disk"}
      />
      {hasFlushList && (
        <>
          <Flow d="M22 30 H5 V184 H10" />
          <Box x={14} y={166} width={186} height={36} lines={["フラッシュリストに入れる"]} kind="memory" />
        </>
      )}
    </Picture>
  );
}

const NONE = "記録しない形";
const FLUSH_ONLY = "redo を書かずにフラッシュリストだけに入れる形";

const modeOf = (mode: string) => ({ rule: "log-mode", part: `rows.${mode}` });

export const logMode: Answer = {
  lead: (
    <p>
      いつも書くわけではない。mini-transaction はログのモードを持ち、何のためにページを変えるかで、redo
      ログに書くものが変わる
    </p>
  ),
  ask: "何のためにページを変えるか",
  cases: [
    {
      id: "change",
      when: "普通の変更",
      then: "変更ごとに redo ログレコードを書く",
      figure: (
        <Change
          label="ページの変更ごとの redo ログレコードを書き、変えたページをフラッシュリストに入れる"
          change={["ページを変える"]}
          redo={["変更ごとの redo ログレコード"]}
          hasFlushList
        />
      ),
      effect: "ログのモードは、すべて記録する形 (既定)",
      details: [modeOf("すべて記録する形"), { rule: "collect-records" }, { rule: "copy-on-commit" }],
      simulation: "変更の redo ログを、ログバッファにコピーする",
    },
    {
      id: "reorganize",
      when: "再編成と先頭からの削除",
      then: "個々のレコードの操作は書かず、その型の redo ログレコードを 1 つ書く",
      figure: (
        <Change
          label="再編成と先頭からの削除は、個々のレコードの操作を書かず、その型の redo ログレコードで表す"
          change={["再編成、先頭からの削除"]}
          redo={["その型の redo ログレコード"]}
          skipped="個々のレコードの操作"
        />
      ),
      effect: `個々のレコードの操作の間は、ログのモードを${NONE}にする`,
      details: [
        modeOf(NONE),
        { rule: "type-effects", part: "rows.再編成" },
        { rule: "type-effects", part: "rows.先頭からの削除" },
      ],
    },
    {
      id: "copy",
      when: "末尾のレコードのコピー",
      then: "1 つの redo ログレコードの中に、短い挿入の中身を並べる",
      figure: (
        <Change
          label="末尾のレコードのコピーは、その型の redo ログレコードの中に、短い挿入の中身を並べる"
          change={["末尾のレコードを", "新しいページへコピーする"]}
          redo={["末尾のレコードのコピーの型:", "短い挿入の中身の並び"]}
        />
      ),
      effect: "ログのモードは、短い挿入の形",
      details: [modeOf("短い挿入の形"), { rule: "type-effects", part: "rows.末尾のレコードのコピー" }],
    },
    {
      id: "bulk-load",
      when: "インデックスの一括ロード",
      then: "redo ログに書かず、ページをフラッシュリストにだけ入れる",
      figure: (
        <Change
          label="インデックスの一括ロードは、redo ログレコードを書かず、ページをフラッシュリストにだけ入れる"
          change={["インデックスの一括ロード"]}
          hasFlushList
        />
      ),
      effect: `ログのモードは、${FLUSH_ONLY}`,
      details: [modeOf(FLUSH_ONLY)],
    },
    {
      id: "recovery",
      when: "クラッシュリカバリの適用",
      then: "redo ログレコードを適用するときに、新しい redo ログレコードを書かない",
      figure: (
        <Change
          label="クラッシュリカバリは、redo ログレコードをページに適用するときに、新しい redo ログレコードを書かない"
          change={["redo ログレコードを", "ページに適用する"]}
          hasFlushList
        />
      ),
      effect: `ログのモードは、${NONE}`,
      details: [modeOf(NONE)],
    },
  ],
  common: [],
};
