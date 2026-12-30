import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

type Props = { changes: string[]; rows: string; how?: string; made: string[]; isMade?: boolean; label: string };

/** The changes that take the way, and below them what the way does to the definition, the rows and the new files. */
function Method({ changes, rows, how, made, isMade = true, label }: Props) {
  return (
    <Picture width={262} height={272} label={label}>
      <Label x={10} y={16} text="この方式になる変更" anchor="start" isStrong />
      {changes.map((change, at) => (
        <Label key={change} x={10} y={36 + at * 18} text={change} anchor="start" />
      ))}
      <Box x={10} y={112} width={242} height={30} lines={["新しい定義に変える"]} isMarked />
      <Box x={10} y={154} width={242} height={30} lines={[rows]} kind="disk" />
      {how !== undefined && <Flow d="M50 184 V217" text={how} x={58} y={205} anchor="start" />}
      <Box x={10} y={220} width={242} height={46} lines={made} kind={isMade ? "plain" : "off"} isMarked={isMade} />
    </Picture>
  );
}

export const alterMethod: Answer = {
  lead: (
    <p>
      図は、1 つの ALTER TABLE で 1 種類の変更だけをし、方式を ALGORITHM
      で指定しない場合。テーブルには行がある。太い枠の箱は、書き換えるか、新しく作るもの
    </p>
  ),
  ask: "ALTER TABLE で、何を変えるか",
  cases: [
    {
      id: "instant",
      when: "カラムを足す、消す、名前を変える",
      then: "INSTANT",
      figure: (
        <Method
          changes={["ADD COLUMN", "DROP COLUMN", "RENAME COLUMN"]}
          rows="行は書き換えない"
          made={["B+Tree もテーブルも作らない"]}
          isMade={false}
          label="INSTANT は、定義だけを変え、行は書き換えない"
        />
      ),
      effect: "カラムを足すか消すときは、INPLACE でテーブルを作り直すこともある",
      details: [
        { rule: "alter-method", part: "rows.`ADD COLUMN` / `DROP COLUMN` / `RENAME COLUMN`" },
        { rule: "instant-definition" },
        { rule: "rename-referenced-column" },
      ],
      next: "add-column-rebuild",
    },
    {
      id: "in-place",
      when: "インデックスを足す、消すなど",
      then: "INPLACE で、テーブルは作り直さない",
      figure: (
        <Method
          changes={["ADD INDEX、ADD UNIQUE", "DROP INDEX", "DROP FOREIGN KEY", "MODIFY COLUMN (VARCHAR を伸ばす)"]}
          rows="行は書き換えない"
          how="行を読んで作る"
          made={["ADD INDEX と ADD UNIQUE だけ、", "インデックスの B+Tree を作る"]}
          label="作り直さない INPLACE は、行を書き換えず、足すインデックスの B+Tree だけを作る"
        />
      ),
      effect: "VARCHAR を伸ばす変更は、255 バイトをまたぐと COPY になる",
      details: [
        { rule: "alter-method", part: "rows.`ADD INDEX` / `ADD UNIQUE`" },
        { rule: "alter-method", part: "rows.`DROP INDEX`" },
        { rule: "alter-method", part: "rows.`DROP FOREIGN KEY`" },
        {
          rule: "alter-method",
          part: "rows.`MODIFY COLUMN` で VARCHAR の最大のバイト数を伸ばすだけの変更",
        },
      ],
      next: "varchar-length",
    },
    {
      id: "rebuild",
      when: "主キーか、NULL を許すかを変える",
      then: "INPLACE で、テーブルを作り直す",
      figure: (
        <Method
          changes={["DROP PRIMARY KEY と", "ADD PRIMARY KEY を同時に指定", "MODIFY COLUMN (NULL を許すか)"]}
          rows="元のテーブルの行を読む"
          how="ストレージエンジンが入れる"
          made={["新しいテーブル", "すべての行が入る"]}
          label="作り直す INPLACE は、ストレージエンジンがすべての行を新しいテーブルに入れる"
        />
      ),
      effect: "主キーを消すだけの変更は、エラーになる",
      details: [
        { rule: "alter-method", part: "rows.`ADD PRIMARY KEY`" },
        { rule: "alter-method", part: "rows.`DROP PRIMARY KEY`" },
        { rule: "drop-primary-key" },
        {
          rule: "alter-method",
          part: "rows.`MODIFY COLUMN` で NULL を許すかどうかだけを変える変更",
        },
        { rule: "not-null-change", figure: <p>理由: MineSQL は strict モードに固定するため</p> },
      ],
      next: "rebuild-writes",
    },
    {
      id: "copy",
      when: "型を変える、外部キーを足す",
      then: "COPY",
      figure: (
        <Method
          changes={["MODIFY COLUMN (型を変える)", "ADD FOREIGN KEY"]}
          rows="元のテーブルの行を読む"
          how="サーバーがコピーする"
          made={["中間テーブル", "すべての行が入る"]}
          label="COPY は、サーバーがすべての行を中間テーブルにコピーする"
        />
      ),
      effect: "ADD FOREIGN KEY では、既存の行が外部キーに合うかを検査する",
      details: [
        { rule: "alter-method", part: "rows.`MODIFY COLUMN` による型の変更" },
        { rule: "alter-method", part: "rows.`ADD FOREIGN KEY`" },
        {
          rule: "add-foreign-key",
          figure: <p>理由: MineSQL は、外部キーの検査を無効にする設定を持たないため</p>,
        },
      ],
    },
  ],
  common: ["instant-whole-statement"],
};
