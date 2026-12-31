import type { Answer } from "../questions/answer";
import { Versions } from "./versions";

type Props = { oldest: number; result: string; label: string };

/** The versions of a row whose newest one, from 10 to 20, is about to be rolled back. */
function RolledBack({ oldest, result, label }: Props) {
  return (
    <Versions
      record={{ value: 20, isDeleteMarked: false }}
      versions={[
        { id: 103, value: 20, said: "これから戻す" },
        { id: 101, value: 10 },
        { id: 89, value: oldest },
      ]}
      result={result}
      label={label}
    />
  );
}

export const secondaryRollback: Answer = {
  lead: (
    <p>
      キーのフィールドを変えた更新を戻すときは、今の行から作ったセカンダリインデックスのレコードを消すか、削除マークを付ける。図では、値を
      10 から 20 に変えた更新を戻す。ID はトランザクション ID で、ID 101 の変更が見えない Read View が残っている
    </p>
  ),
  ask: "古いバージョンのどれかが、そのレコードを要るか",
  cases: [
    {
      id: "needed",
      when: "要る",
      then: "削除マークを付ける",
      figure: (
        <RolledBack
          oldest={20}
          result="削除マークを付けて残す"
          label="2 つ前のバージョンが、レコードと同じ値 20 を持つ"
        />
      ),
      effect: "古いバージョンを読む Read View のために、レコードを残す",
      details: [{ rule: "secondary-mark-or-remove", part: "cases.1" }],
    },
    {
      id: "not-needed",
      when: "要らない",
      then: "消す",
      figure: (
        <RolledBack oldest={30} result="レコードを消す" label="どの古いバージョンも、レコードの値 20 を持たない" />
      ),
      effect: "更新を戻した後は、このレコードを使うバージョンが無い",
      details: [{ rule: "secondary-mark-or-remove", part: "otherwise" }],
    },
  ],
  common: ["rollback-actions", "no-secondary-rollback", "restore-value-source"],
};
