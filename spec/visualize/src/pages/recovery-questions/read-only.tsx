import type { ReactNode } from "react";
import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

type Props = { flushLsn: number; judged: string; label: string; children: ReactNode };

/** The two LSNs that the judgment compares, and below it what the startup does. */
function Judgment({ flushLsn, judged, label, children }: Props) {
  return (
    <Picture width={460} height={236} label={label}>
      <Box x={20} y={10} width={190} height={44} lines={["チェックポイントの LSN", "900"]} kind="disk" />
      <Label x={230} y={38} text={flushLsn === 900 ? "=" : "≠"} isStrong />
      <Box x={250} y={10} width={190} height={44} lines={["フラッシュ LSN", `${flushLsn}`]} kind="disk" />
      <Flow d="M230 58 V75" />
      <Box x={20} y={78} width={420} height={34} lines={[judged]} kind="memory" />
      <Flow d="M230 112 V129" />
      {children}
    </Picture>
  );
}

const PARTS: { lines: string[]; isDone: boolean }[] = [
  { lines: ["テーブルを読む", "できる"], isDone: true },
  { lines: ["テーブルに書き込む", "エラーになる"], isDone: false },
  { lines: ["パージ、ロールバック", "動かさない"], isDone: false },
  { lines: ["定期的なチェックポイント", "書かない"], isDone: false },
];

export const readOnly: Answer = {
  lead: (
    <p>
      起動は、チェックポイントの LSN とフラッシュ LSN が違うか、チェックポイントの LSN より後に redo
      ログレコードがあると、クラッシュリカバリが要ると判定する。図の起動では、リカバリを強制する段階は
      0。この起動の前に動いていたサーバーは、読み書きできる設定で起動し、ページを変えてから終わった
    </p>
  ),
  ask: "前に、サーバーはどう終わったか",
  cases: [
    {
      id: "shutdown",
      when: "正常終了 (設定 0 か 1)",
      then: "起動するが、書き込めない",
      figure: (
        <Judgment
          flushLsn={900}
          judged="後の redo ログレコードも無いので、クラッシュリカバリは要らない"
          label="2 つの LSN が同じなので起動し、テーブルを読むことだけができる"
        >
          {PARTS.map(({ lines, isDone }, at) => (
            <Box
              key={lines[0]}
              x={20 + (at % 2) * 215}
              y={132 + Math.floor(at / 2) * 52}
              width={205}
              height={44}
              lines={lines}
              kind={isDone ? "memory" : "off"}
            />
          ))}
        </Judgment>
      ),
      effect: "設定 1 の正常終了で戻しきれなかったトランザクションも、戻さない",
      details: [
        { rule: "read-only-write-error" },
        { rule: "read-only-no-purge" },
        { rule: "rollback-rest-background" },
      ],
    },
    {
      id: "crash",
      when: "クラッシュか、正常終了 (設定 2)",
      then: "起動しない",
      figure: (
        <Judgment
          flushLsn={500}
          judged="クラッシュリカバリが要る"
          label="2 つの LSN が違うので、クラッシュリカバリが要ると判定し、起動を止める"
        >
          <Box x={20} y={132} width={420} height={96} lines={["起動を止める"]} kind="off" isMarked />
        </Judgment>
      ),
      effect: "設定 2 の正常終了は、ダーティーページを書き出さず、フラッシュ LSN も書かない",
      details: [{ rule: "read-only-stops-on-recovery" }, { rule: "recovery-needed" }],
    },
  ],
  common: ["read-only-startup", "recovery-config"],
};
