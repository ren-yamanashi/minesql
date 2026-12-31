import { Box, Label, Picture } from "../buffer-questions/shapes";
import { type Difference, Versus } from "../buffer-questions/tables";
import type { Answer } from "../questions/answer";
import { inMySQLOf } from "../rules/model";
import { places } from "./places";

const { ruleOf } = places.rules;

function stated(item: string, id: string, isAbsent = false): Difference {
  const rule = ruleOf(id);
  if (rule?.shape !== "invariant") throw new Error(`no invariant: ${id}`);
  return { item, mysql: inMySQLOf(rule), minesql: rule.statement, isAbsent };
}

const SEGMENTS = "ロールバックセグメントの数";

function segments(): Difference {
  const rule = ruleOf("segment-config");
  const row = rule?.shape === "lookup" ? rule.rows.find(({ key }) => key[0] === SEGMENTS) : undefined;
  if (rule === undefined || row === undefined) throw new Error(`no row: ${SEGMENTS}`);
  return {
    item: SEGMENTS,
    mysql: inMySQLOf(rule, "name"),
    minesql: `サーバーの設定ファイルの値で持ち、既定は ${row.value[0]}`,
  };
}

type Part = { lines: string[]; height: number; isMarked?: boolean };

const WIDTH = 156;
const TOP = 28;

const pageHeader: Part = { lines: ["ページのヘッダーなど", "86 バイト"], height: 40 };
const logHeader: Part = { lines: ["undo ログヘッダー", "46 バイト"], height: 40 };
const xa: Part = { lines: ["XA の欄", "140 バイト"], height: 60, isMarked: true };
const recordAt = (position: string): Part => ({ lines: ["最初のレコード", position], height: 40 });

/** The first page of an undo log from its top down to its first record. */
function FirstPage({ x, title, parts }: { x: number; title: string; parts: Part[] }) {
  const tops = parts.map((_, at) => TOP + parts.slice(0, at).reduce((sum, { height }) => sum + height, 0));
  return (
    <>
      <Label x={x} y={18} text={title} anchor="start" isStrong />
      {parts.map((part, at) => (
        <Box
          key={part.lines.join()}
          x={x}
          y={tops[at]}
          width={WIDTH}
          height={part.height - 3}
          lines={part.lines}
          kind={part.isMarked ? "dirty" : "memory"}
          isMarked={part.isMarked}
        />
      ))}
    </>
  );
}

function FirstRecord() {
  return (
    <Picture
      width={330}
      height={216}
      label="MySQL は undo ログヘッダーの後ろに XA の欄を足すので、最初の undo ログレコードが 272 バイト目かそれより後ろになり、MineSQL は 132 バイト目になる"
    >
      <FirstPage x={4} title="MySQL" parts={[pageHeader, logHeader, xa, recordAt("272 バイト目か、その後ろ")]} />
      <FirstPage x={170} title="MineSQL" parts={[pageHeader, logHeader, recordAt("132 バイト目")]} />
    </Picture>
  );
}

export const unlikeMysql: Answer = {
  lead: (
    <p>
      undo ログの仕組みは、InnoDB 8.4 の既定の構成と同じにする。変えられるのは設定ファイルの値だけで、持たない部品
      (一時テーブル、XA、バイナリログ、ページ外格納、暗号化) の分だけ、undo ログの欄と状態を減らす
    </p>
  ),
  ask: "undo ログの、どの部分についてか",
  cases: [
    {
      id: "segments",
      when: "ロールバックセグメント",
      then: "undo テーブルスペースにだけ置き、数は設定ファイルの値で持つ",
      figure: (
        <Versus
          differences={[
            stated("置くテーブルスペース", "segments-only-in-undo-tablespace"),
            segments(),
            stated("undo テーブルスペースの数", "undo-tablespace-count"),
          ]}
        />
      ),
      effect: "一時テーブルを持たないので、一時テーブルのための redo を書かない undo ログを持たない",
      details: [
        { rule: "segments-only-in-undo-tablespace" },
        { rule: "segment-config" },
        { rule: "undo-tablespace-count" },
      ],
    },
    {
      id: "header",
      when: "undo ログの状態とヘッダー",
      then: "XA の準備済みの状態と、XA と GTID の欄を持たない",
      figure: (
        <>
          <Versus
            differences={[
              stated("XA の準備済みの状態と、XA と GTID の欄", "no-xa", true),
              stated("先頭ページの最初の undo ログレコードの位置", "first-record-position"),
            ]}
          />
          <FirstRecord />
        </>
      ),
      effect: "XA とバイナリログを持たないので、XA と GTID のための undo ログヘッダーの欄を持たない",
      details: [{ rule: "no-xa" }, { rule: "first-record-position" }],
    },
    {
      id: "parts",
      when: "ページ外格納と暗号化",
      then: "どちらも持たない",
      figure: <Versus differences={[stated("ページ外のカラムを変えたかの印", "no-off-page-flag")]} />,
      effect: "undo ログの暗号化を持たない",
      details: [{ rule: "no-off-page-flag" }, { rule: "off-page-flag" }],
    },
  ],
  common: [],
};
