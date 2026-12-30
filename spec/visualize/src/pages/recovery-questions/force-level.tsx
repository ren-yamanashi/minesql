import { Box, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

/** The processing of a startup in its order, each with the level from which it is left out. */
const STEPS = [
  { text: "redo ログを適用する", skippedFrom: 6 },
  { text: "トランザクションを作り直す", skippedFrom: 5 },
  { text: "ディクショナリの変更を戻す", skippedFrom: 3 },
  { text: "DDL ログを再生する", skippedFrom: 1 },
  { text: "バックグラウンドで戻す", skippedFrom: 2 },
  { text: "パージする", skippedFrom: 2 },
];

const STEP = 36;

const stateOf = (skippedFrom: number, [min, max]: [number, number]): string => {
  if (skippedFrom <= min) return "省く";
  return skippedFrom <= max ? `${skippedFrom} から省く` : "行う";
};

function Startup({ levels, label }: { levels: [number, number]; label: string }) {
  return (
    <Picture width={262} height={250} label={label}>
      {STEPS.map(({ text, skippedFrom }, at) => {
        const state = stateOf(skippedFrom, levels);
        return (
          <g key={text}>
            <Box
              x={4}
              y={4 + at * STEP}
              width={178}
              height={28}
              lines={[text]}
              kind={state === "行う" ? "memory" : "off"}
            />
            <Label x={190} y={22 + at * STEP} text={state} anchor="start" isMuted={state === "行う"} />
          </g>
        );
      })}
      <Label x={4} y={240} text="INSERT、UPDATE、DELETE はエラー" anchor="start" isStrong />
    </Picture>
  );
}

export const forceLevel: Answer = {
  lead: (
    <p>
      データファイルが破損したときにデータを読み出せるよう、リカバリを強制する段階 (0〜6)
      で、クラッシュリカバリの処理のどこまでを省くかを決める。既定の 0
      は何も省かない。上の段階は、下の段階の処理をすべて含む。1
      以上では、どの段階でもユーザーのテーブルの行を変えられない
    </p>
  ),
  ask: "どの段階で起動するか (図は、起動の処理を行う順に並べたもの)",
  cases: [
    {
      id: "1",
      when: "段階 1",
      then: "破損したページを見つけても、動かし続ける",
      figure: <Startup levels={[1, 1]} label="DDL ログの再生だけを省く" />,
      effect: "サーバーが起動時に行うディクショナリの更新も省く。テーブルの作成と削除はできる",
      details: [
        { rule: "force-level-effects", part: "rows.1" },
        { rule: "force-level-limits", part: "rows.1 以上" },
      ],
    },
    {
      id: "2-4",
      when: "段階 2〜4",
      then: "バックグラウンドで変更を戻さず、パージもしない",
      figure: <Startup levels={[2, 4]} label="段階 2 からバックグラウンドの処理を、3 からロールバックの全部を省く" />,
      effect:
        "段階 4 が起動のときに省く処理は、段階 3 と同じ。違いは、テーブルの作成、名前の変更、TRUNCATE もエラーになること",
      details: [
        { rule: "force-level-effects", part: "rows.2" },
        { rule: "force-level-effects", part: "rows.3" },
        { rule: "force-level-effects", part: "rows.4" },
        { rule: "force-level-limits", part: "rows.4 以上" },
      ],
    },
    {
      id: "5",
      when: "段階 5",
      then: "undo ログを見ない",
      figure: <Startup levels={[5, 5]} label="redo ログの適用だけを行う" />,
      effect: "未完了のトランザクションの変更も、コミット済みの変更と同じように読める。テーブルの削除もエラーになる",
      details: [
        { rule: "force-level-effects", part: "rows.5" },
        { rule: "force-level-limits", part: "rows.5 以上" },
      ],
    },
    {
      id: "6",
      when: "段階 6",
      then: "redo ログも適用しない",
      figure: <Startup levels={[6, 6]} label="図の処理をすべて省く" />,
      effect: "読み取り専用の起動になる。クラッシュの後でも、起動を止めない",
      details: [
        { rule: "force-level-effects", part: "rows.6" },
        { rule: "force-level-limits", part: "rows.6" },
      ],
    },
  ],
  common: ["force-level"],
};
