import { divide, type Full, placeOf } from "./divide";
import "./split-figure.css";

const CELL = 42;

function Cells({ keys, full }: { keys: number[]; full: Full }) {
  return (
    <div className="split-cells">
      {keys.map((key) => (
        <span key={key} className={key === full.key ? "is-new" : undefined}>
          {key}
        </span>
      ))}
    </div>
  );
}

/** The full node with the new record over the place it goes to, and the two nodes after the split. */
export function SplitFigure({ full }: { full: Full }) {
  const { left, right, newSide } = divide(full);
  const { records, last, key } = full;
  return (
    <div className="split-figure">
      <div className="split-before" style={{ width: records.length * CELL }}>
        <span className="split-incoming" style={{ left: placeOf(full) * CELL }}>
          {key}
        </span>
        <Cells keys={records} full={full} />
        <span className="split-last" style={{ left: (records.indexOf(last) + 0.5) * CELL }}>
          最後の挿入
        </span>
      </div>
      <span className="split-arrow" role="img" aria-label="分割すると" />
      <div className="split-after">
        {[
          { keys: left, isNew: newSide === "left" },
          { keys: right, isNew: newSide === "right" },
        ].map(({ keys, isNew }) => (
          <div key={keys[0]} className={isNew ? "is-new-node" : undefined}>
            <Cells keys={keys} full={full} />
            <small>{isNew ? "新しいノード" : "元のノード"}</small>
          </div>
        ))}
      </div>
    </div>
  );
}
