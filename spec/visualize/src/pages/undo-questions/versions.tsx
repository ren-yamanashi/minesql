import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";

/** A version of the row. `said` is what the picture says of one that is not compared with the record. */
export type Version = { id: number; value: number; said?: string };

type Props = {
  /** The record of the secondary index that is removed or kept. */
  record: { value: number; isDeleteMarked: boolean };
  /** From the newest version to the oldest one. */
  versions: Version[];
  result: string;
  label: string;
};

const ROW = 50;
const TOP = 104;
const WIDTH = 212;

/** A record of a secondary index over the versions of its row, with which of them have the value of the record. */
export function Versions({ record, versions, result, label }: Props) {
  return (
    <Picture width={340} height={TOP + versions.length * ROW + 24} label={label}>
      <Label x={10} y={16} text="セカンダリインデックスのレコード" anchor="start" />
      <Box
        x={10}
        y={24}
        width={WIDTH}
        height={44}
        lines={[`値 ${record.value}`, record.isDeleteMarked ? "削除マークつき" : "削除マークなし"]}
        isMarked
      />
      <Label x={10} y={TOP - 10} text="クラスタ化インデックスのバージョン (上ほど新しい)" anchor="start" />
      {versions.map(({ id, value, said }, at) => {
        const y = TOP + at * ROW;
        const isEqual = said === undefined && value === record.value;
        const compared = isEqual ? `値 ${record.value} と等しい` : "等しくない";
        return (
          <g key={id}>
            {at > 0 && <Flow d={`M116 ${y - ROW + 34} V${y - 3}`} />}
            <Box
              x={10}
              y={y}
              width={WIDTH}
              height={34}
              lines={[`${at === 0 ? "今のバージョン" : `${at} つ前のバージョン`} (ID ${id}): 値 ${value}`]}
              kind={said === undefined ? "memory" : "off"}
              isMarked={isEqual}
            />
            <Label x={232} y={y + 21} text={said ?? compared} anchor="start" isMuted={!isEqual} isStrong={isEqual} />
          </g>
        );
      })}
      <Label x={10} y={TOP + versions.length * ROW + 12} text={result} anchor="start" isStrong />
    </Picture>
  );
}
