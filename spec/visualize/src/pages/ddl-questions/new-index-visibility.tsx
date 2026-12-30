import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

const WIDTH = 205;

type Props = { first: string[]; reading: string[]; judged: string[]; isUsable: boolean; label: string };

/** The transaction on the left and the DDL on the right, with the time running down. */
function Timeline({ first, reading, judged, isUsable, label }: Props) {
  return (
    <Picture width={460} height={288} label={label}>
      <Label x={10 + WIDTH / 2} y={16} text="トランザクション A" isStrong />
      <Label x={245 + WIDTH / 2} y={16} text="DDL" isStrong />
      <Box x={10} y={26} width={WIDTH} height={44} lines={first} kind="thread" />
      <Box
        x={245}
        y={86}
        width={WIDTH}
        height={62}
        lines={["t にインデックスを作り、", "コミットする", "トランザクション ID は 30"]}
        kind="thread"
      />
      <Box x={10} y={164} width={WIDTH} height={44} lines={reading} kind="thread" />
      <Box x={10} y={236} width={WIDTH} height={44} lines={judged} kind={isUsable ? "memory" : "off"} isMarked />
      <Flow d="M112 70 V161" />
      <Flow d="M112 208 V233" />
      <Flow d="M230 26 V277" text="時間" x={230} y={16} />
    </Picture>
  );
}

export const newIndexVisibility: Answer = {
  lead: (
    <p>
      トランザクション A は、DDL より前に始まり、DDL の後にテーブル t を読む。分離レベルは REPEATABLE READ で、最初の
      Consistent Read で作った Read View を最後まで使う。インデックスは、作った DDL のトランザクションの ID を持つ。A は
      DDL の前に t を使っておらず、DDL の間に t の行を変えたトランザクションも無い
    </p>
  ),
  ask: "トランザクション A は、いつ Read View を作ったか",
  cases: [
    {
      id: "visible",
      when: "DDL のコミットの後",
      then: "使える",
      figure: (
        <Timeline
          first={["トランザクションを始める", "まだ何も読まない"]}
          reading={["t を読むために、", "Read View を作る"]}
          judged={["ID 30 は Read View から見える", "インデックスで読む"]}
          isUsable
          label="Read View を DDL のコミットの後に作ったので、作ったばかりのインデックスを使える"
        />
      ),
      effect: "トランザクションを始めた時点ではなく、Read View を作った時点で決まる",
      details: [{ rule: "index-states" }],
    },
    {
      id: "invisible",
      when: "DDL のコミットの前",
      then: "使えない",
      figure: (
        <Timeline
          first={["ほかのテーブルを読むために、", "Read View を作る"]}
          reading={["t を、作ったばかりの", "インデックスで読もうとする"]}
          judged={["ID 30 は Read View から見えない", "エラーを返す"]}
          isUsable={false}
          label="Read View を DDL のコミットの前に作ったので、作ったばかりのインデックスでは読めない"
        />
      ),
      effect: "破損の印が無いので、返すのはテーブルの定義が変わったエラー",
      details: [{ rule: "unusable-index-error" }],
    },
  ],
  common: ["usable-index"],
};
