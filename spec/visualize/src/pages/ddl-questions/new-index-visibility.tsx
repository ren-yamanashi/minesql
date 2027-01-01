import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

const WIDTH = 212;

type Props = { first: string[]; reading: string[]; judged: string[]; isUsable: boolean; label: string };

/** The transaction on the left and the DDL on the right, with the time running down. */
function Timeline({ first, reading, judged, isUsable, label }: Props) {
  return (
    <Picture width={460} height={288} label={label}>
      <Label x={10 + WIDTH / 2} y={16} text="T1" isStrong />
      <Label x={245 + WIDTH / 2} y={16} text="DDL" isStrong />
      <Box x={10} y={26} width={WIDTH} height={44} lines={first} kind="thread" />
      <Box
        x={245}
        y={86}
        width={WIDTH}
        height={62}
        lines={["t にインデックスを作り、", "コミットする", "トランザクション ID は 101"]}
        kind="thread"
      />
      <Box x={10} y={164} width={WIDTH} height={44} lines={reading} kind="thread" />
      <Box x={10} y={236} width={WIDTH} height={44} lines={judged} kind={isUsable ? "memory" : "off"} isMarked />
      <Flow d="M116 70 V161" />
      <Flow d="M116 208 V233" />
      <Flow d="M230 26 V277" text="時間" x={230} y={16} />
    </Picture>
  );
}

export const newIndexVisibility: Answer = {
  lead: (
    <p>
      トランザクション T1 は、DDL より前に始まり、DDL の後にテーブル t を読む。分離レベルは REPEATABLE READ で、最初の
      Consistent Read で作った Read View を最後まで使う。インデックスは、作った DDL のトランザクションの ID
      を持つ。走査で集めたエントリーを一時ファイルに書き終えるまでに、ほかのトランザクションがエントリーの挿入を行ログに書いていれば、そのうち最大の
      ID も持つ。T1 は DDL の前に t を使っていない
    </p>
  ),
  ask: "T1 は、いつ Read View を作ったか",
  cases: [
    {
      id: "visible",
      when: "DDL のコミットの後",
      then: "使える",
      figure: (
        <Timeline
          first={["トランザクションを始める", "まだ何も読まない"]}
          reading={["t を読むために、", "Read View を作る"]}
          judged={["ID 101 は Read View から見える", "インデックスで読む"]}
          isUsable
          label="Read View を DDL のコミットの後に作ったので、作ったばかりのインデックスを使える"
        />
      ),
      effect:
        "トランザクションを始めた時点ではなく、Read View を作った時点で決まる。DDL は、行を変えたトランザクションが終わるのを待ってコミットするので、行ログに挿入を書いたトランザクションの ID も見える",
      details: [{ rule: "index-states" }],
      simulation: "DDL のコミットの後に作った Read View で、作ったインデックスを読む",
    },
    {
      id: "invisible",
      when: "DDL のコミットの前",
      then: "使えない",
      figure: (
        <Timeline
          first={["ほかのテーブルを読むために、", "Read View を作る"]}
          reading={["t を、作ったばかりの", "インデックスで読もうとする"]}
          judged={["ID 101 は Read View から見えない", "エラーを返す"]}
          isUsable={false}
          label="Read View を DDL のコミットの前に作ったので、作ったばかりのインデックスでは読めない"
        />
      ),
      effect:
        "行ログに挿入を書いたトランザクションの ID が見えても、使えない。破損の印が無いので、返すのはテーブルの定義が変わったエラー",
      details: [{ rule: "unusable-index-error" }],
      simulation: "DDL のコミットの前に作った Read View で、作ったインデックスを読む",
    },
  ],
  common: ["usable-index"],
};
