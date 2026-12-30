import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

type Props = {
  record: string[];
  file: string;
  /** The part that is added to the file. */
  added?: string;
  /** Whether the file goes out of the list of the files that were found. */
  isRemoved?: boolean;
  result: string;
  label: string;
};

/** A redo log record of a file operation, and the file on the disk that the startup found. */
function Operation({ record, file, added, isRemoved = false, result, label }: Props) {
  const width = added === undefined ? 242 : 160;
  return (
    <Picture width={262} height={206} label={label}>
      <Label x={10} y={18} text="redo ログレコード" anchor="start" />
      <Box x={10} y={28} width={242} height={44} lines={record} kind="disk" />
      <Flow d="M90 72 V123" />
      <Label x={102} y={104} text="発見したファイル" anchor="start" />
      <Box x={10} y={126} width={width} height={36} lines={[file]} kind={isRemoved ? "off" : "memory"} />
      {added !== undefined && (
        <Box x={10 + width} y={126} width={242 - width} height={36} lines={[added]} kind="memory" isMarked />
      )}
      <Label x={10} y={192} text={result} anchor="start" isStrong />
    </Picture>
  );
}

export const fileOperations: Answer = {
  lead: (
    <p>
      クラッシュリカバリは、テーブルスペースのファイルを発見してから、redo ログを読む。ページの redo
      ログレコードは集めて後で適用するが、ファイルの操作の redo
      ログレコードは、集めずに解析の時点で処理する。図は、チェックポイントより後にある記録の処理
    </p>
  ),
  ask: "どの操作の記録か",
  cases: [
    {
      id: "create",
      when: "作成",
      then: "テーブルスペースを開く",
      figure: (
        <Operation
          record={["作成", "名前は t1.ibd"]}
          file="t1.ibd"
          result="名前が同じなので、開く"
          label="発見したファイルの名前が記録と同じ t1.ibd なので、開く"
        />
      ),
      effect: "ファイルが無いか、名前が記録と違えば、何もしない",
      details: [{ rule: "file-operation-create" }],
    },
    {
      id: "delete",
      when: "削除",
      then: "削除済みとして控える",
      figure: (
        <Operation
          record={["削除", "名前は t1.ibd"]}
          file="t1.ibd (一覧から外す)"
          isRemoved
          result="削除済みとして控える"
          label="t1.ibd を、発見したファイルの一覧から外す"
        />
      ),
      effect: "このテーブルスペースのファイルが見つからなくても、起動を止めない",
      details: [{ rule: "file-operations", part: "rows.削除" }],
      next: "missing-tablespace",
    },
    {
      id: "extend",
      when: "伸長",
      then: "記録の大きさまで伸ばす",
      figure: (
        <Operation
          record={["伸長", "128 KB まで伸ばした"]}
          file="t1.ibd の 80 KB"
          added="0 で埋める"
          result="128 KB まで伸ばす"
          label="80 KB の t1.ibd を、記録の大きさの 128 KB まで伸ばす"
        />
      ),
      effect: "ファイルがもう記録の大きさ以上なら、伸ばさない",
      details: [{ rule: "file-operations", part: "rows.伸長" }],
    },
    {
      id: "rename",
      when: "名前の変更",
      then: "ファイルを変えない",
      figure: (
        <Operation
          record={["名前の変更", "t1.ibd から t2.ibd へ"]}
          file="t1.ibd"
          result="t1.ibd のまま変えない"
          label="名前の変更の記録があっても、発見したファイル t1.ibd の名前を変えない"
        />
      ),
      effect: "記録の形式を確かめるだけ",
      details: [{ rule: "file-operations", part: "rows.名前の変更" }],
    },
  ],
  common: ["file-operations-at-parse", "file-operations-before-checkpoint"],
};
