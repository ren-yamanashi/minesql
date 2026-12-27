import { type Life, type Reading, readingOf } from "./reading";
import "./lifeline.css";

const VERSIONS = [0, 1, 2, 3];
const STEP = 64;

const readings: Record<Reading, string> = {
  skip: "値は無い",
  default: "既定値",
  read: "値を読む",
  discard: "読んで捨てる",
};

/** The versions a column was there in, against the version the record was written in. */
export function Lifeline({ life, version }: { life: Life; version: number }) {
  const { added, dropped = VERSIONS.length } = life;
  return (
    <div className="lifeline" style={{ width: VERSIONS.length * STEP }}>
      <small>行バージョン</small>
      <ol>
        {VERSIONS.map((one) => (
          <li key={one} className={one === version ? "is-record" : undefined}>
            {one}
          </li>
        ))}
      </ol>
      <div className="lifeline-column" style={{ marginLeft: added * STEP, width: (dropped - added) * STEP }}>
        カラム
      </div>
      <span className="lifeline-record" style={{ left: version * STEP, width: STEP }}>
        レコード
      </span>
      <strong>{readings[readingOf(life, version)]}</strong>
    </div>
  );
}
