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
    <Picture width={500} height={136} label="位置を保存してから使うまでの、ページの変更回数">
      <Label x={10} y={16} text={ruleOf("saved-position-valid")?.actor ?? ""} anchor="start" isMuted />
      <Box x={10} y={28} width={140} height={52} lines={["位置を保存する", `ページの変更回数 ${SAVED}`]} />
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
      <Label x={250} y={116} text={`保存した値 ${SAVED} ${isChanged ? "≠" : "="} 今の値 ${now}`} isStrong />
    </Picture>
  );
}

/** From saving a position to using it, when the cursor does not compare the modify count of the page. */
function SearchAgain({ when }: { when: string }) {
  return (
    <Picture width={500} height={136} label={`${when}ときは、ページの変更回数を比べずに、保存したキーで探し直す`}>
      <Label x={10} y={16} text={ruleOf("saved-position-valid")?.actor ?? ""} anchor="start" isMuted />
      <Box x={10} y={28} width={140} height={52} lines={["位置を保存する", `ページの変更回数 ${SAVED}`]} />
      <Flow d="M150 54 H337" text="変更回数を増やす操作は無い" x={244} y={46} />
      <Box x={340} y={28} width={150} height={52} lines={["保存したキーで探し直す"]} isMarked />
      <Label x={250} y={100} text={when} />
      <Label x={250} y={120} text={`保存した値 ${SAVED} と今の値 ${SAVED} は比べない`} isStrong />
    </Picture>
  );
}

const LATCH_BUSY = "ブロックのラッチがすぐに取れない";
const RESTRUCTURE = "ノードの分割やマージをする操作で位置を復元する";
const NOT_COMPARED = "変更回数が増えていなくても、保存したレコードの位置は使わない";

export const savedPosition: Answer = {
  ask: "ページの変更回数を比べるときか。比べるなら、位置を保存してから使うまでの間に、変更回数は増えたか",
  cases: [
    {
      id: "same",
      when: "比べるときで、増えていない",
      then: "保存したレコードの位置を、そのまま使う",
      figure: <SavedPosition isChanged={false} />,
      effect: "保存した値と今の値が同じ",
      details: [{ rule: "saved-position-valid" }],
    },
    {
      id: "changed",
      when: "比べるときで、増えた",
      then: "保存した値と今の値が合わなくなる",
      figure: <SavedPosition isChanged />,
      effect: "保存したレコードの位置は、古くなっているかもしれない",
      details: [{ rule: "modify-count-increment" }],
    },
    {
      id: "latch-busy",
      when: LATCH_BUSY,
      then: "値を比べずに、保存したキーで探し直す",
      figure: <SearchAgain when={LATCH_BUSY} />,
      effect: NOT_COMPARED,
      details: [{ rule: "saved-position-valid" }],
    },
    {
      id: "restructure",
      when: "ノードの分割やマージをする操作",
      then: "値を比べずに、保存したキーで探し直す",
      figure: <SearchAgain when={RESTRUCTURE} />,
      effect: NOT_COMPARED,
      details: [{ rule: "saved-position-valid" }],
    },
  ],
  common: ["modify-count-init"],
};
