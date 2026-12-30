import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";

const TOP = 28;
const HEIGHT = 42;
const STEP = 56;
const LEFT = { x: 10, width: 160 };
const RIGHT = { x: 192, width: 138 };

export type Step = {
  /** What the session sends, or what happens to it. */
  does: string;
  /** The transaction after that. */
  state: string[];
  isMarked?: boolean;
};

/** `rows` is the number of the steps of the longest case, so that the pictures of a question have the same height. */
type Props = { steps: Step[]; rows: number; result: string; label: string };

/** What a session does from top to bottom, with the state of its transaction after each of them. */
export function Trace({ steps, rows, result, label }: Props) {
  const height = TOP + rows * STEP + 20;
  return (
    <Picture width={340} height={height} label={label}>
      <Label x={LEFT.x} y={18} text="セッション" anchor="start" />
      <Label x={RIGHT.x} y={18} text="トランザクション" anchor="start" />
      {steps.map(({ does, state, isMarked }, at) => {
        const y = TOP + at * STEP;
        const middle = y + HEIGHT / 2;
        return (
          <g key={does}>
            <Box {...LEFT} y={y} height={HEIGHT} lines={[does]} kind="thread" />
            <Flow d={`M${LEFT.x + LEFT.width} ${middle} H${RIGHT.x - 3}`} />
            <Box {...RIGHT} y={y} height={HEIGHT} lines={state} kind="memory" isMarked={isMarked} />
          </g>
        );
      })}
      <Label x={10} y={height - 10} text={result} anchor="start" isStrong />
    </Picture>
  );
}
