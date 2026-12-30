import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

const CELL = 80;
const SAVED_COUNT = 3;
const BEFORE = [10, 20, 30];

const placeOf = (keys: number[], key: number) => 10 + keys.indexOf(key) * CELL;

type PageProps = { y: number; title: string; count: number; keys: number[]; at: number };

/** The records of the page with the one that the cursor is on. */
function Page({ y, title, count, keys, at }: PageProps) {
  return (
    <>
      <Label x={254} y={y + 14} text={title} anchor="start" />
      <Label x={254} y={y + 30} text={`変更回数 ${count}`} anchor="start" />
      {keys.map((key) => (
        <Box
          key={key}
          x={placeOf(keys, key)}
          y={y}
          width={CELL - 10}
          height={34}
          lines={[`${key}`]}
          kind="memory"
          isMarked={key === at}
        />
      ))}
    </>
  );
}

type Props = { count: number; keys: number[]; at: number; how: string; result: string; label: string };

/** The page when the cursor was saved, above the page when the wait has ended. */
function Resumed({ count, keys, at, how, result, label }: Props) {
  const from = placeOf(BEFORE, 20) + 35;
  const to = placeOf(keys, at) + 35;
  return (
    <Picture width={340} height={170} label={label}>
      <Page y={6} title="待つ前" count={SAVED_COUNT} keys={BEFORE} at={20} />
      <Flow d={`M${from} 40 V62 H${to} V91`} text={how} x={134} y={76} anchor="start" />
      <Page y={94} title="待った後" count={count} keys={keys} at={at} />
      <Label x={10} y={160} text={result} anchor="start" isStrong />
    </Picture>
  );
}

export const resumeAfterWait: Answer = {
  lead: (
    <p>
      昇順の走査が、レコード 20
      の行ロックを待つ。待つ前に、レコードのキーとページの変更回数を保存し、ページのラッチを解放する。待ちがエラーで終わったときは、カーソルを戻さない。太枠はカーソルの位置
    </p>
  ),
  ask: "ページの変更回数は、保存したときと同じか。違うなら、同じキーのレコードがあるか",
  cases: [
    {
      id: "same",
      when: "同じ",
      then: "保存した位置にそのまま戻る",
      figure: (
        <Resumed
          count={3}
          keys={BEFORE}
          at={20}
          how="そのまま戻る"
          result="20 の行ロックを、もう一度要求する"
          label="ページが変わっていないので、保存した位置に戻る"
        />
      ),
      effect: "ページのラッチをすぐに取れなければ、変更回数が違うときと同じように探し直す",
      details: [{ rule: "latch-before-wait" }],
    },
    {
      id: "found",
      when: "違い、同じキーのレコードがある",
      then: "キーで探し直し、同じレコードに戻る",
      figure: (
        <Resumed
          count={4}
          keys={[20, 30]}
          at={20}
          how="20 を探す"
          result="20 の行ロックを、もう一度要求する"
          label="ほかのレコードがページから消えて変更回数が変わったので、キー 20 を探し直す"
        />
      ),
      effect: "別のページに移っていても見つかる",
      details: [{ rule: "latch-before-wait" }],
    },
    {
      id: "gone",
      when: "違い、同じキーのレコードが無い",
      then: "次のレコードに進む",
      figure: (
        <Resumed
          count={4}
          keys={[10, 30]}
          at={30}
          how="20 が無い"
          result="30 の行ロックを要求する"
          label="20 が消えているので、探し直して着いた 10 の次の 30 に進む"
        />
      ),
      effect: "逆順の走査なら、探し直して着いた 10 で続ける",
      details: [{ rule: "wait-ends-on-remove" }, { rule: "rc-forget-new-lock" }],
    },
  ],
  common: ["wait-error"],
};
