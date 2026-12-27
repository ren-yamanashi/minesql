import "./usage.css";

/** How much of a node its records take, against the threshold of the merge. */
export function Usage({ percent }: { percent: number }) {
  return (
    <div className="usage">
      <span className="usage-threshold">50%</span>
      <div className="usage-node">
        <span style={{ width: `${percent}%` }}>データ量</span>
      </div>
    </div>
  );
}
