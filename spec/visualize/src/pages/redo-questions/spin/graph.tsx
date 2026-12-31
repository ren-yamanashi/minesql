import { Label, Picture, Stroke } from "../../buffer-questions/shapes";
import { limitOf, marksOf, settings } from "./limit";
import "./graph.css";

const LEFT = 54;
const RIGHT = 194;
const TOP = 24;
const BOTTOM = 130;

const { low, half, high } = marksOf();
const top = limitOf(low);

const xOf = (usage: number) => LEFT + ((RIGHT - LEFT) * usage) / 100;
const yOf = (limit: number) => BOTTOM - ((BOTTOM - TOP) * limit) / top;

const COURSE: [number, number][] = [
  [0, 0],
  [low, 0],
  [low, top],
  [half, limitOf(half)],
  [high, settings.spins],
  [high, 0],
  [100, 0],
];

const pathOf = (points: [number, number][]) =>
  points.map(([usage, limit], at) => `${at === 0 ? "M" : "L"}${xOf(usage)} ${yOf(limit)}`).join(" ");

type Props = {
  label: string;
  /** The usages of the CPU in % of all cores that the case is about. */
  range: [number, number];
  /** Whether the sync is so slow that the limit is 0 at any usage. */
  isSlow?: boolean;
  /** A usage whose limit the picture names. */
  example?: number;
};

/** The limit of the spins by the usage of the CPU, with the usages of a case marked. */
export function Graph({ label, range: [from, to], isSlow = false, example }: Props) {
  const course = isSlow
    ? pathOf([
        [0, 0],
        [100, 0],
      ])
    : pathOf(COURSE);
  return (
    <Picture width={214} height={172} label={label}>
      <rect className="redo-spin-range" x={xOf(from)} y={TOP} width={xOf(to) - xOf(from)} height={BOTTOM - TOP} />
      <Stroke d={`M${LEFT} ${TOP - 8} V${BOTTOM} H${RIGHT + 8}`} />
      {isSlow && <path className="redo-spin-former" d={pathOf(COURSE)} />}
      <Stroke d={course} isMarked />
      <Label x={LEFT - 6} y={yOf(top) + 4} text={String(top)} anchor="end" isMuted />
      <Label x={LEFT - 6} y={yOf(settings.spins) + 4} text={String(settings.spins)} anchor="end" isMuted />
      <Label x={LEFT - 6} y={BOTTOM + 4} text="0" anchor="end" isMuted />
      {[low, half, high, 100].map((usage) => (
        <Label key={usage} x={xOf(usage)} y={BOTTOM + 16} text={`${usage}%`} isMuted />
      ))}
      <Label x={LEFT} y={12} text="スピンの上限回数" anchor="start" />
      <Label x={RIGHT + 8} y={BOTTOM + 34} text="CPU の使用率 (全コア)" anchor="end" />
      {example !== undefined && (
        <>
          <circle className="redo-spin-point" cx={xOf(example)} cy={yOf(limitOf(example))} r="4" />
          <Label
            x={xOf(example) + 8}
            y={yOf(limitOf(example)) - 4}
            text={`${example}% で ${limitOf(example)} 回`}
            anchor="start"
            isStrong
          />
        </>
      )}
    </Picture>
  );
}
