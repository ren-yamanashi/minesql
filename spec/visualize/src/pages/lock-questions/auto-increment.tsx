import { Box, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

type Owner = "T1" | "T2";
type Reservation = { by: Owner; from: number; to: number };

const CELL = 53;

const valuesOf = ({ from, to }: Reservation) => Array.from({ length: to - from + 1 }, (_, at) => from + at);
const textOf = ({ by, from, to }: Reservation) =>
  `${by} が ${from === to ? `${from}` : `${from} から ${to}`} を予約する`;

type Props = { reservations: Reservation[]; result: string; label: string };

/** The reservations in the order they are made, and below them the owner of each value. */
function Values({ reservations, result, label }: Props) {
  return (
    <Picture width={340} height={222} label={label}>
      <Label x={10} y={18} text="予約した順" anchor="start" />
      {reservations.map((reservation, at) => (
        <Label
          key={reservation.from}
          x={24}
          y={40 + at * 20}
          text={`${at + 1}. ${textOf(reservation)}`}
          anchor="start"
        />
      ))}
      <Label x={10} y={138} text="AUTO_INCREMENT の値" anchor="start" />
      {reservations.flatMap((reservation) =>
        valuesOf(reservation).map((value) => (
          <Box
            key={value}
            x={10 + (value - 1) * CELL}
            y={146}
            width={CELL - 4}
            height={42}
            lines={[`${value}`, reservation.by]}
            kind={reservation.by === "T1" ? "memory" : "dirty"}
          />
        )),
      )}
      <Label x={10} y={212} text={result} anchor="start" isStrong />
    </Picture>
  );
}

export const autoIncrement: Answer = {
  lead: (
    <p>
      どの挿入も、カウンタから値を予約する間だけテーブルのミューテックスを持つ。図では、T1 と T2 が 1 つずつ INSERT
      を実行し、どちらも 3 行を同じテーブルに挿入する
    </p>
  ),
  ask: "挿入する行の数が、始める前に分かるか",
  cases: [
    {
      id: "known",
      when: "分かる (e.g. INSERT ... VALUES)",
      then: "全部の行の値を 1 回で予約する",
      figure: (
        <Values
          reservations={[
            { by: "T1", from: 1, to: 3 },
            { by: "T2", from: 4, to: 6 },
          ]}
          result="T1 の値は、1 から 3 の続き番号"
          label="T1 が 1 から 3 を、T2 が 4 から 6 を、それぞれ 1 回で予約する"
        />
      ),
      effect: "予約は 1 つずつ進むので、間にほかのステートメントの値は入らない",
      details: [{ rule: "auto-inc-mutex-scope" }],
    },
    {
      id: "unknown",
      when: "分からない (e.g. INSERT ... SELECT)",
      then: "値を何回かに分けて予約する",
      figure: (
        <Values
          reservations={[
            { by: "T1", from: 1, to: 1 },
            { by: "T2", from: 2, to: 2 },
            { by: "T1", from: 3, to: 4 },
            { by: "T2", from: 5, to: 6 },
          ]}
          result="T1 の値は 1、3、4 で、間に T2 の値が入る"
          label="T1 と T2 が交互に予約するので、値も交互に並ぶ"
        />
      ),
      effect: "同時に挿入するほかのステートメントが、予約と予約の間に値を予約できる",
      details: [{ rule: "auto-inc-split-reservation" }, { rule: "auto-inc-mutex-scope" }],
    },
  ],
  common: ["auto-inc-mutex-only", "auto-inc-mode-fixed", "auto-inc-explicit-value"],
};
