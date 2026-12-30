import { Box, Label, Picture, Stroke } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

const BLOCK = 140;
const LEFT = 20;

type Part = { width: number; lines: string[]; isComplete: boolean };
type Props = { third: string[]; end: number; parts: Part[]; result: string; label: string };

/** Three log blocks, the place where the redo log ends, and the mini-transactions on the blocks. */
function End({ third, end, parts, result, label }: Props) {
  return (
    <Picture width={460} height={250} label={label}>
      <Label x={LEFT} y={18} text="読むログブロック" anchor="start" />
      {[["番号 10", "データの長さ 512"], ["番号 11", "データの長さ 512"], third].map((lines, at) => (
        <Box
          key={lines[0]}
          x={LEFT + at * BLOCK}
          y={28}
          width={BLOCK}
          height={48}
          lines={lines}
          kind={at * BLOCK < end ? "disk" : "off"}
          isMarked={at === 2}
        />
      ))}
      <Stroke d={`M${LEFT + end} 76 V176`} isMarked />
      <Label x={LEFT + end} y={194} text="redo ログの終わり" />
      <Label x={LEFT} y={112} text="mini-transaction の redo ログレコード" anchor="start" />
      {parts.map(({ width, lines, isComplete }, at) => (
        <Box
          key={lines[0]}
          x={LEFT + parts.slice(0, at).reduce((sum, part) => sum + part.width, 0)}
          y={122}
          width={width}
          height={44}
          lines={lines}
          kind={isComplete ? "memory" : "dirty"}
        />
      ))}
      <Label x={LEFT} y={240} text={result} anchor="start" isStrong />
    </Picture>
  );
}

export const redoEnd: Answer = {
  lead: (
    <p>
      redo ログの終わりは、ログブロック (512 バイト)
      のヘッダーの番号、エポック番号、データの長さと、チェックサムから分かる。終わりの手前の mini-transaction
      は、区切りの redo ログレコードまで読めたときだけ適用する。図の A と B は、複数の redo ログレコードからなる
    </p>
  ),
  ask: "最後の mini-transaction (図の B) の、どこで redo ログが終わったか",
  cases: [
    {
      id: "after-mark",
      when: "区切りまで読めて終わった",
      then: "B も適用する",
      figure: (
        <End
          third={["番号 12", "データの長さ 200"]}
          end={336}
          parts={[
            { width: 180, lines: ["A", "区切りがある"], isComplete: true },
            { width: 156, lines: ["B", "区切りがある"], isComplete: true },
          ]}
          result="A と B を、redo ログレコードのハッシュに入れる"
          label="データの長さが 512 より小さいブロックまでを読んで終わり、A も B も区切りまで読める"
        />
      ),
      effect: "データの長さが 512 より小さいログブロックは、そのブロックまでを読んで終わる",
      details: [{ rule: "redo-end" }, { rule: "complete-mini-transaction-only", part: "rows.区切りまで読めた" }],
    },
    {
      id: "before-mark",
      when: "区切りまで読めずに終わった",
      then: "B は適用しない",
      figure: (
        <End
          third={["番号が 12 でない", "前に使ったときの内容"]}
          end={280}
          parts={[
            { width: 180, lines: ["A", "区切りがある"], isComplete: true },
            { width: 100, lines: ["B", "区切りが無い"], isComplete: false },
          ]}
          result="A だけを、redo ログレコードのハッシュに入れる"
          label="番号の違うブロックの手前で終わり、B は区切りまで読めない"
        />
      ),
      effect: "番号が違うログブロックは読まない。redo ログの書き込みは、A の終わりの位置から再開する",
      details: [
        { rule: "redo-end" },
        { rule: "complete-mini-transaction-only", part: "rows.区切りまで読めずに redo ログが終わった" },
        { rule: "resume-redo-writes" },
      ],
      simulation: "コミットを区切りまで読めない",
    },
  ],
  common: ["parse-start", "mini-transaction-end-mark"],
};
