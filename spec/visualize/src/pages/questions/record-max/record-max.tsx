import type { Answer } from "../answer";
import { Arrow, Incoming, Nodes } from "../nodes/nodes";
import { sizesOf } from "./sizes";
import "./record-max.css";

/** Two records of the limit in the free space of an empty node, with the half of the space between them. */
function Band() {
  const { space, half, max } = sizesOf();
  const width = `${(max / space) * 100}%`;
  return (
    <div className="record-max">
      <small>空のノードの空き容量 {space} バイト</small>
      <div className="record-max-band">
        <span style={{ width }}>{max} バイト</span>
        <span style={{ width }}>{max} バイト</span>
      </div>
      <small className="record-max-half">半分は {half} バイト</small>
    </div>
  );
}

export const recordMax: Answer = {
  ask: "上限の大きさのレコードを、どのノードに挿入するか",
  cases: [
    {
      id: "empty",
      when: "空のノード",
      then: "上限の大きさのレコードでも、2 つ入る",
      figure: <Band />,
      effect: "上限は、空のノードの空き容量の半分より 1 バイト小さい",
      details: [{ rule: "record-max" }, { rule: "empty-free-space" }],
      next: "value-bytes",
    },
    {
      id: "full",
      when: "満杯のノード",
      then: "分割後の 2 つのノードの、どちらかに必ず入る",
      figure: (
        <>
          <Incoming text="25" size={2} />
          <Nodes nodes={[{ cells: "10 20 30 40", label: "2 マスが、ノードの半分" }]} />
          <Arrow label="分割すると" />
          <Nodes nodes={[{ cells: "10 20 +25:2" }, { cells: "30 40 _ _" }]} />
        </>
      ),
      effect: "1 レコードが空のノードの空き容量の半分より小さいので、分割が常に成功する",
      details: [{ rule: "split-always-fits" }],
      next: "split-point",
    },
  ],
  common: [],
};
