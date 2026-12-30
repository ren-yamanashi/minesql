import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

type Props = { name: string; hasDeletion: boolean; noted: string; isStopped?: boolean; label: string };

/** The redo log records of a tablespace whose file is not found, and what comes of the startup. */
function Missing({ name, hasDeletion, noted, isStopped = false, label }: Props) {
  return (
    <Picture width={340} height={268} label={label}>
      <Label x={10} y={18} text={`${name}の redo ログレコード`} anchor="start" />
      <Box x={10} y={28} width={156} height={44} lines={["ページの変更"]} kind="disk" />
      <Box
        x={174}
        y={28}
        width={156}
        height={44}
        lines={[hasDeletion ? "テーブルスペースの削除" : "削除の記録は無い"]}
        kind={hasDeletion ? "disk" : "off"}
        isMarked
      />
      <Flow d="M88 72 V97" text="ファイルが無い" x={98} y={90} anchor="start" />
      <Box x={10} y={100} width={320} height={34} lines={["ページの変更を、適用せずに読み飛ばす"]} kind="memory" />
      <Flow d="M88 134 V151" />
      <Box x={10} y={154} width={320} height={34} lines={[noted]} kind="memory" />
      <Flow d="M88 188 V213" text="適用し終えた" x={98} y={206} anchor="start" />
      <Label x={10} y={240} text={isStopped ? "起動を止める" : "起動を続ける"} anchor="start" isStrong />
    </Picture>
  );
}

export const missingTablespace: Answer = {
  lead: (
    <p>
      redo ログレコードのテーブルスペースのファイルが無ければ、その redo
      ログレコードは適用できない。図の起動では、リカバリを強制する段階は 0
    </p>
  ),
  ask: "何のテーブルスペースか。redo ログに、そのテーブルスペースの削除の記録があるか",
  cases: [
    {
      id: "deleted",
      when: "テーブルで、削除の記録がある",
      then: "読み飛ばすだけで済ませる",
      figure: (
        <Missing
          name="テーブル"
          hasDeletion
          noted="削除済みなので、控えない"
          label="削除の記録があるので、読み飛ばして起動を続ける"
        />
      ),
      effect: "ファイルが無いのは、テーブルスペースを削除したから",
      details: [{ rule: "missing-tablespace-record" }],
    },
    {
      id: "not-deleted",
      when: "テーブルで、削除の記録が無い",
      then: "起動を止める",
      figure: (
        <Missing
          name="テーブル"
          hasDeletion={false}
          noted="見つからないテーブルスペースとして控える"
          isStopped
          label="削除の記録が無いので、見つからないテーブルスペースとして控え、適用の後に起動を止める"
        />
      ),
      effect: "リカバリを強制する段階が 1 以上なら、起動を止めない",
      details: [{ rule: "missing-tablespace-record" }, { rule: "missing-tablespaces-stop" }],
      next: "force-level",
    },
    {
      id: "undo",
      when: "undo テーブルスペース",
      then: "起動を続ける",
      figure: (
        <Missing
          name="undo テーブルスペース"
          hasDeletion={false}
          noted="控えても、起動を止める対象から除く"
          label="undo テーブルスペースは、削除の記録が無くても起動を続ける"
        />
      ),
      effect: "切り捨ての途中でクラッシュすると、ファイルが無いことがある",
      details: [{ rule: "missing-tablespaces-stop" }, { rule: "undo-truncate-on-open" }],
    },
  ],
  common: ["skip-missing-tablespace"],
};
