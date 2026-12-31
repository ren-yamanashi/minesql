import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

const TOP = 28;
const HEIGHT = 40;
const STEP = 60;

type Step = { lines: string[]; isMarked?: boolean };
type Props = { versions: string[][]; steps: Step[]; result: string; label: string };

/** The versions of the row with id 20 side by side, and what the UPDATE of T1 does with it from top to bottom. */
function Scan({ versions, steps, result, label }: Props) {
  const width = 320 / versions.length - (versions.length - 1) * 5;
  return (
    <Picture width={340} height={286} label={label}>
      <Label x={10} y={18} text="id 20 の行" anchor="start" />
      {versions.map((lines, at) => (
        <Box
          key={lines.join()}
          x={10 + at * (width + 10)}
          y={TOP}
          width={width}
          height={HEIGHT}
          lines={lines}
          kind="memory"
        />
      ))}
      {steps.map(({ lines, isMarked }, at) => {
        const y = TOP + (at + 1) * STEP;
        return (
          <g key={lines.join()}>
            <Flow d={`M${330 - width / 2} ${y - STEP + HEIGHT} V${y - 3}`} />
            <Box x={10} y={y} width={320} height={HEIGHT} lines={lines} isMarked={isMarked} />
          </g>
        );
      })}
      <Label x={10} y={276} text={result} anchor="start" isStrong />
    </Picture>
  );
}

function Released() {
  return (
    <Scan
      versions={[["最後にコミットされたバージョン", "在庫 5"]]}
      steps={[
        { lines: ["X のレコードロックを取る"] },
        { lines: ["在庫 = 0 に合わない"] },
        { lines: ["X のレコードロックを解放する"], isMarked: true },
      ]}
      result="ほかのトランザクションは、id 20 を変えられる"
      label="待たずに取った行ロックを、WHERE に合わないと分かった時点で解放する"
    />
  );
}

function Skipped() {
  return (
    <Scan
      versions={[
        ["T2 の変更、進行中", "在庫 0"],
        ["コミットされたバージョン", "在庫 5"],
      ]}
      steps={[
        { lines: ["在庫 5 は、在庫 = 0 に合わない"] },
        { lines: ["ロックを待たずに、次のレコードへ進む"], isMarked: true },
      ]}
      result="T1 は、id 20 に行ロックを持たない"
      label="T2 がロックしている行は、最後にコミットされたバージョンが WHERE に合わなければ、待たずに飛ばす"
    />
  );
}

function Kept() {
  return (
    <Scan
      versions={[
        ["T2 の変更、進行中", "在庫 5"],
        ["コミットされたバージョン", "在庫 0"],
      ]}
      steps={[
        { lines: ["在庫 0 は、在庫 = 0 に合う"] },
        { lines: ["ロックを取って読み直す", "T2 のコミットまで待つ"] },
        { lines: ["在庫 5 は合わないが、解放しない"], isMarked: true },
      ]}
      result="id 20 の行ロックは残る"
      label="WHERE に合った行を読み直すために T2 を待ち、待って得た行ロックは、合わなくなっても解放しない"
    />
  );
}

export const unmatchedRow: Answer = {
  lead: (
    <p>
      READ COMMITTED の T1 が、<code>UPDATE ... WHERE 在庫 = 0</code>{" "}
      でクラスタ化インデックスを走査する。在庫にインデックスは無い。一意なキーの等値検索では、T1
      はロックされている行を待つ
    </p>
  ),
  ask: "その行を、ほかのトランザクションがロックしているか。最後にコミットされたバージョンは WHERE に合うか",
  cases: [
    {
      id: "released",
      when: "ロックしていない",
      then: "合わないと分かった時点で解放する",
      figure: <Released />,
      effect: "解放するのは、このステートメントが新しく取った行ロック",
      details: [{ rule: "rc-release-unmatched" }, { rule: "rc-release-delete-marked" }],
    },
    {
      id: "skipped",
      when: "ロックしていて、そのバージョンが合わない",
      then: "待たずに、次のレコードへ進む",
      figure: <Skipped />,
      effect: "コミットされたバージョンが無い行も、待たずに飛ばす",
      details: [{ rule: "rc-update-no-wait" }, { rule: "rc-update-recheck", part: "otherwise" }],
    },
    {
      id: "kept",
      when: "ロックしていて、そのバージョンが合う",
      then: "待って得た行ロックは、合わなくても残る",
      figure: <Kept />,
      effect: "解放するのは、T1 のトランザクションの終わり",
      details: [{ rule: "rc-update-recheck", part: "cases.1" }, { rule: "rc-keep-waited" }],
    },
  ],
  common: ["read-committed-record-only"],
};
