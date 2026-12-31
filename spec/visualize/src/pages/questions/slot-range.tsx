import { type NodeText, Nodes } from "./nodes/nodes";
import "./slot-range.css";

const keys = [10, 20, 30, 40, 50, 60, 70, 80];

type Way = { name: string; slots: NodeText[]; cost: string };

const ways: Way[] = [
  {
    name: "1 スロットが 1 個を所有すると",
    slots: keys.map((key) => ({ cells: String(key) })),
    cost: "挿入のたびに、スロットが増える",
  },
  {
    name: "1 スロットが全部を所有すると",
    slots: [{ cells: keys.join(" ") }],
    cost: "線形に辿る区間が、ノードの全部になる",
  },
  {
    name: "4 個以上 8 個以下に保つと",
    slots: [{ cells: keys.slice(0, 4).join(" ") }, { cells: keys.slice(4).join(" ") }],
    cost: "辿るのは 8 個までで、スロットを分けるのは 8 個を超えたときだけ",
  },
];

/** The same records owned by slots in three ways, with what each way costs. A box is what one slot owns. */
export function SlotRange() {
  return (
    <div className="slot-range">
      <p>所有数を 4 個以上 8 個以下に保ち、ディレクトリの更新と線形の探索の両方を短くする</p>
      <div>
        {ways.map(({ name, slots, cost }) => (
          <div key={name}>
            <small>{name}</small>
            <Nodes nodes={slots} />
            <small>{cost}</small>
          </div>
        ))}
      </div>
    </div>
  );
}
