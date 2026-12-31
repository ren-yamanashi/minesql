import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

type Left = "synced" | "lost" | "none";

const RECORDS = [["undo ログへ", "書き込む"], ["行を変える"], ["undo ログの", "状態を変える"]];

const LEFT_TEXT: Record<Left, string> = { synced: "同期済み", lost: "同期の前に失われる", none: "まだ無い" };

type Props = { state: Left; label: string };

/** What the redo log on the disk has of the transaction at the crash, and what the startup makes of it. */
function Crash({ state, label }: Props) {
  const isCommitted = state === "synced";
  return (
    <Picture width={340} height={250} label={label}>
      <Label x={10} y={18} text="クラッシュのときの、redo ログの中身" anchor="start" />
      {RECORDS.map((lines, at) => {
        const left = at < 2 ? "synced" : state;
        const x = 10 + at * 108;
        return (
          <g key={lines[0]}>
            <Box
              x={x}
              y={28}
              width={104}
              height={44}
              lines={lines}
              kind={left === "synced" ? "disk" : "off"}
              isMarked={at === 2}
            />
            <Label x={x + 52} y={90} text={LEFT_TEXT[left]} isMuted />
          </g>
        );
      })}
      <Flow d="M170 98 V123" text="起動" x={180} y={114} anchor="start" />
      <Box
        x={10}
        y={126}
        width={320}
        height={34}
        lines={[`undo ログの状態は「${isCommitted ? "取っておく" : "進行中"}」`]}
        kind="memory"
      />
      <Flow d="M170 160 V177" />
      <Box
        x={10}
        y={180}
        width={320}
        height={34}
        lines={[isCommitted ? "トランザクションを作り直さない" : "進行中のトランザクションとして作り直す"]}
        kind="memory"
      />
      <Label
        x={10}
        y={240}
        text={isCommitted ? "行の変更は残る" : "undo ログで、行の変更を戻す"}
        anchor="start"
        isStrong
      />
    </Picture>
  );
}

const OWNERS = ["T1", "T2", "T1", "T2"];

/** The redo log records of two transactions in the order they were written, with what their heads hold. */
function Mixed() {
  return (
    <Picture
      width={560}
      height={132}
      label="redo ログレコードの先頭の欄からは、どのトランザクションの変更かが分からない"
    >
      <Label x={10} y={16} text="2 つのトランザクション T1 と T2 の redo ログレコード (書いた順)" anchor="start" />
      {OWNERS.map((owner, at) => (
        <g key={`${owner}${at}`}>
          <Label x={75 + at * 136} y={38} text={`${owner} の変更`} isMuted />
          <Box
            x={10 + at * 136}
            y={46}
            width={130}
            height={58}
            lines={["型", "テーブルスペース ID", "ページ番号"]}
            kind="disk"
          />
        </g>
      ))}
      <Label x={10} y={124} text="先頭の欄に、トランザクション ID は無い" anchor="start" isStrong />
    </Picture>
  );
}

export const commitRecord: Answer = {
  lead: (
    <>
      <p>
        redo ログには、コミットとロールバックの記録を書かない。redo ログレコードは、先頭にトランザクション ID も持たない
      </p>
      <Mixed />
      <p>
        未完了のトランザクションかどうかは、クラッシュリカバリが undo ログから判定する。下の図のトランザクションは
        UPDATE で 1 行を変え、使用量がページの 3/4 未満の undo ログを 1 ページだけ使ったので、コミットは undo
        ログの状態を「進行中」から「取っておく」に変える。クラッシュでは OS も止まり、同期していない redo ログは失われる
      </p>
    </>
  ),
  ask: "いつクラッシュしたか",
  cases: [
    {
      id: "before-commit",
      when: "コミットの前",
      then: "変更を戻す",
      figure: <Crash state="none" label="undo ログの状態は進行中のままなので、起動の後に変更を戻す" />,
      effect: "行の変更が redo ログにあっても、トランザクションの全体を戻す",
      details: [{ rule: "undo-first" }],
    },
    {
      id: "before-sync",
      when: "コミットの後で、同期の前",
      then: "コミットの前と同じく、変更を戻す",
      figure: <Crash state="lost" label="状態の変更が redo ログに残らないので、起動の後に変更を戻す" />,
      effect: "同期を待っている途中なので、コミットの完了はまだ返していない",
      details: [{ rule: "commit-waits-sync" }],
    },
    {
      id: "after-sync",
      when: "コミットの同期の後",
      then: "変更は残る",
      figure: <Crash state="synced" label="状態の変更が redo ログに残るので、起動の後も変更が残る" />,
      effect: "コミットの記録の代わりに、undo ログの状態の変更が redo ログに残る",
      details: [{ rule: "commit-always-syncs" }],
      simulation: "コミットして、同期を待つ",
    },
  ],
  common: ["no-transaction-id"],
};
