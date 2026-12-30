import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

const LOG = { from: 700, to: 1000, x: 20, width: 420, y: 146, height: 38 };

const placeOf = (lsn: number) => LOG.x + ((lsn - LOG.from) / (LOG.to - LOG.from)) * LOG.width;

type Props = { isWritten: boolean; result: string; label: string };

/** The two fields of a file header over the redo log, which is read from the LSN of the chosen field. */
function Fields({ isWritten, result, label }: Props) {
  const chosen = isWritten ? 900 : 800;
  return (
    <Picture width={460} height={250} label={label}>
      <Label x={20} y={18} text="ファイルヘッダーのチェックポイントの欄" anchor="start" />
      <Box
        x={20}
        y={28}
        width={200}
        height={48}
        lines={["ブロック 1 (前回)", "LSN 800"]}
        kind="disk"
        isMarked={!isWritten}
      />
      <Box
        x={240}
        y={28}
        width={200}
        height={48}
        lines={["ブロック 3 (今回)", isWritten ? "LSN 900" : "チェックサムが合わない"]}
        kind={isWritten ? "disk" : "off"}
        isMarked={isWritten}
      />
      <Flow
        d={`M${placeOf(chosen)} 76 V${LOG.y - 3}`}
        text="選んだ欄の LSN"
        x={placeOf(chosen) + 8}
        y={108}
        anchor="start"
      />
      <Label x={20} y={136} text="redo ログ" anchor="start" />
      <Box x={LOG.x} y={LOG.y} width={placeOf(chosen) - LOG.x} height={LOG.height} lines={["読まない"]} kind="off" />
      <Box
        x={placeOf(chosen)}
        y={LOG.y}
        width={LOG.x + LOG.width - placeOf(chosen)}
        height={LOG.height}
        lines={["ここから終わりまで読む"]}
        kind="disk"
      />
      {[800, 900].map((lsn) => (
        <Label key={lsn} x={placeOf(lsn)} y={LOG.y + LOG.height + 18} text={`${lsn}`} />
      ))}
      <Label x={20} y={240} text={result} anchor="start" isStrong />
    </Picture>
  );
}

export const checkpointField: Answer = {
  lead: (
    <p>
      チェックポイントの LSN は、redo ログファイルのファイルヘッダーにある 2 つの欄 (ブロック 1 と 3) へ、1
      回ごとに入れ替えて書く。図では、前回は 800 をブロック 1 に、今回は 900 をブロック 3
      に書く途中か、書いた後にクラッシュした。どちらの LSN
      も、このファイルの受け持つ範囲にある。クラッシュリカバリの後は、選んだ欄でない方の欄にも同じ LSN
      を書いて揃え、また 1 回ごとの入れ替えを続ける
    </p>
  ),
  ask: "起動のときに、どの欄を正しく読めるか",
  cases: [
    {
      id: "both",
      when: "両方の欄",
      then: "LSN の大きい方を使う",
      figure: (
        <Fields
          isWritten
          result="今回のチェックポイントから読む"
          label="800 と 900 の両方を読めるので、900 から redo ログを読む"
        />
      ),
      effect: "すべての redo ログファイルの欄のうち、LSN が最も大きい欄を選ぶ",
      details: [{ rule: "checkpoint-lsn-choice" }],
    },
    {
      id: "one",
      when: "片方の欄だけ",
      then: "正しく読める方を使う",
      figure: (
        <Fields
          isWritten={false}
          result="前回のチェックポイントから読む"
          label="今回の欄のチェックサムが合わないので、前回の 800 から redo ログを読む"
        />
      ),
      effect: "読む redo ログは増えるが、もうページに入っている変更は適用しない",
      details: [{ rule: "checkpoint-field-unusable" }],
    },
  ],
  common: ["checkpoint-file-range"],
};
