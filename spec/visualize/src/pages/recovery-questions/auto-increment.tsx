import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

type Kept = { value: number; version: number };

const BOX = { x: 160, width: 170, height: 40 };
const STEP = 62;

const linesOf = ({ value, version }: Kept) => [`${value}`, `バージョン ${version}`];

type Props = {
  /** The value that the redo log has after the checkpoint. */
  redo?: Kept;
  buffered: Kept;
  definition: Kept;
  label: string;
};

/** The values in the three places when the table is opened after the startup. The next value comes from the marked one. */
function Places({ redo, buffered, definition, label }: Props) {
  const isBufferedUsed = buffered.version === definition.version;
  const places = [
    { name: ["redo ログ", "(チェックポイントの後)"], lines: redo === undefined ? ["値は無い"] : linesOf(redo) },
    { name: ["控え"], lines: linesOf(buffered) },
    { name: ["テーブルの定義"], lines: linesOf(definition) },
  ];
  return (
    <Picture width={340} height={236} label={label}>
      {places.map(({ name, lines }, at) => {
        const y = 10 + at * STEP;
        const isUnused = at === 0 ? redo === undefined : at === 1 && !isBufferedUsed;
        return (
          <g key={name[0]}>
            {name.map((text, line) => (
              <Label
                key={text}
                x={10}
                y={y + 24 + (line - (name.length - 1) / 2) * 16}
                text={text}
                anchor="start"
                isMuted={line > 0}
              />
            ))}
            <Box
              {...BOX}
              y={y}
              lines={lines}
              kind={isUnused ? "off" : "disk"}
              isMarked={at === (isBufferedUsed ? 1 : 2)}
            />
          </g>
        );
      })}
      {redo !== undefined && <Flow d="M245 50 V69" text="起動のときに書く" x={150} y={66} anchor="end" />}
      {!isBufferedUsed && <Label x={150} y={110} text="使わない" anchor="end" isStrong />}
      <Label x={10} y={208} text="保った最大値は 15" anchor="start" />
      <Label x={10} y={228} text="次に振る値は 16" anchor="start" isStrong />
    </Picture>
  );
}

export const autoIncrement: Answer = {
  lead: (
    <p>
      動的メタデータ (redo ログに記録した、インデックスの破損の印と AUTO_INCREMENT のカウンタ)
      は、控えのテーブルにも書く。テーブルを開くときは、テーブルの定義の値と、メタデータのバージョンが同じ控えの値の、大きい方を保った最大値とする。次に振る値は、保った最大値
      + 1。図では、定義に 10 (バージョン 1) があるテーブルで、INSERT が 15 まで振ってコミットした。図の ALTER TABLE
      は、インデックスを足す
    </p>
  ),
  ask: "INSERT のコミットの後に何をしてから、クラッシュしたか",
  cases: [
    {
      id: "redo",
      when: "何もしていない",
      then: "続きから振る。値は redo ログにある",
      figure: (
        <Places
          redo={{ value: 15, version: 1 }}
          buffered={{ value: 15, version: 1 }}
          definition={{ value: 10, version: 1 }}
          label="クラッシュリカバリが redo ログの 15 を控えに書くので、次は 16 を振る"
        />
      ),
      effect: "クラッシュリカバリの最後に、集めた動的メタデータを控えに書く",
      details: [
        { rule: "auto-increment-places", part: "rows.redo ログ" },
        { rule: "write-back-metadata" },
        { rule: "hold-checkpoint" },
      ],
    },
    {
      id: "buffered",
      when: "チェックポイントだけを書いた",
      then: "続きから振る。値は控えにある",
      figure: (
        <Places
          buffered={{ value: 15, version: 1 }}
          definition={{ value: 10, version: 1 }}
          label="チェックポイントのときに 15 を控えに書いてあるので、次は 16 を振る"
        />
      ),
      effect: "チェックポイントを書く前に、変わった動的メタデータを控えに書く",
      details: [{ rule: "auto-increment-places", part: "rows.控え" }],
    },
    {
      id: "old-version",
      when: "チェックポイントの後に ALTER TABLE をした",
      then: "続きから振る。値は定義にある",
      figure: (
        <Places
          buffered={{ value: 15, version: 1 }}
          definition={{ value: 15, version: 3 }}
          label="ALTER TABLE が定義に 15 を書いてメタデータのバージョンを 3 に進めたので、控えの値は使わない"
        />
      ),
      effect: "ALTER TABLE が、準備とコミットで 1 回ずつ定義の値を書き直して、メタデータのバージョンを 3 に進めた",
      details: [
        { rule: "metadata-version" },
        { rule: "auto-increment-places", part: "rows.テーブルの定義のエンジン固有の情報" },
      ],
    },
  ],
  common: ["redo-before-row", "metadata-table", "metadata-schema"],
};
