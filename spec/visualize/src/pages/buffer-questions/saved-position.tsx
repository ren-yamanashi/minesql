import { ruleOf } from "../buffer-operate/model-text";
import type { Answer } from "../questions/answer";
import { lookupOf } from "./model-values";
import { Box, Flow, Label, Picture } from "./shapes";

/** The modify count of the page when its position is saved, in the example of the pictures. */
const SAVED = 3;

/** The first of the operations that the model says make a saved position stale. */
const [staling] = lookupOf("modify-count-increment").rows;

/** From saving a position to using it, with the operation on the page in between that adds to its modify count. */
function SavedPosition({ isChanged }: { isChanged: boolean }) {
  const now = isChanged ? SAVED + 1 : SAVED;
  return (
    <Picture width={500} height={136} label="位置を控えてから使うまでの、ページの変更回数">
      <Label x={10} y={16} text={ruleOf("saved-position-valid")?.actor ?? ""} anchor="start" isMuted />
      <Box x={10} y={28} width={140} height={52} lines={["位置を控える", `ページの変更回数 ${SAVED}`]} />
      {isChanged ? (
        <>
          <Flow d="M150 54 H187" />
          <Box x={190} y={28} width={130} height={52} lines={[staling.key[0], staling.value[0]]} kind="dirty" />
          <Flow d="M320 54 H357" />
        </>
      ) : (
        <Flow d="M150 54 H357" text="変更回数を増やす操作は無い" x={254} y={46} />
      )}
      <Box x={360} y={28} width={130} height={52} lines={["位置を使う", `今の変更回数 ${now}`]} />
      <Label x={250} y={116} text={`控えた値 ${SAVED} ${isChanged ? "≠" : "="} 今の値 ${now}`} isStrong />
    </Picture>
  );
}

export const savedPosition: Answer = {
  ask: "位置を控えてから使うまでの間に、そのページの変更回数は増えたか",
  cases: [
    {
      id: "same",
      when: "増えていない",
      then: "控えたレコードの位置を、そのまま使う",
      figure: <SavedPosition isChanged={false} />,
      effect: "控えた値と今の値が同じ",
      details: [{ rule: "saved-position-valid" }],
    },
    {
      id: "changed",
      when: "増えた",
      then: "控えた値と今の値が合わなくなる",
      figure: <SavedPosition isChanged />,
      effect: "控えたレコードの位置は、古くなっているかもしれない",
      details: [{ rule: "modify-count-increment" }],
    },
  ],
  common: ["modify-count-init"],
};
