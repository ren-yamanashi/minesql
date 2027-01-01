import { href } from "../../route/route";
import { Versus } from "../buffer-questions/tables";
import { places } from "../ddl-questions/places";
import { RuleText } from "../questions/rule-text";
import { AutoIncrementValues } from "./auto-increment-values";
import { type Change, methodOf, type Named } from "./changes";
import { MethodPicture } from "./method-picture";
import { Coded, nameOf } from "./method-table";
import { VarcharLengths } from "./varchar-lengths";

const rebuildWrites = places.questionOf("rebuild-writes")!;

function Rules({ title, named }: { title: string; named: Named[] }) {
  if (named.length === 0) return null;
  return (
    <section>
      <h3>{title}</h3>
      {named.map(({ rule, part, notes = [] }) => (
        <div key={rule}>
          <RuleText id={rule} part={part} rules={places.rules} />
          {notes.length > 0 && (
            <ul className="ddl-methods-notes">
              {notes.map((note) => (
                <li key={note}>{note}</li>
              ))}
            </ul>
          )}
        </div>
      ))}
    </section>
  );
}

/** What the change rewrites and makes, when it takes another way, and the rules that say so. */
export function ChangeDetails({ change }: { change: Change }) {
  const { id, row, way, exceptionRules, rules, mysql } = change;
  const ownRow: Named[] = row === undefined ? [] : [{ rule: "alter-method", part: `rows.${row}` }];
  return (
    <aside className="ddl-methods-details">
      <h2>
        <Coded text={nameOf(change)} />
      </h2>
      {row !== undefined && way !== undefined && (
        <>
          <strong>
            <Coded text={methodOf(row) ?? ""} />
          </strong>
          <MethodPicture change={change} way={way} />
          <p className="questions-hint">太枠の箱は、書き換えるか、新しく作るもの</p>
          {way === "rebuild" && <a href={href(places.questions, { q: rebuildWrites.id })}>{rebuildWrites.text}</a>}
        </>
      )}
      {id === "varchar" && (
        <section>
          <h3>例: 1 文字が最大 4 バイトの utf8mb4</h3>
          <VarcharLengths />
        </section>
      )}
      {id === "auto-increment" && (
        <section>
          <h3>例: 3 行を持つテーブルで振る値</h3>
          <AutoIncrementValues />
        </section>
      )}
      <Rules title="この方式にならない場合" named={exceptionRules} />
      {mysql !== undefined && (
        <section>
          <h3>MySQL との違い</h3>
          <Versus differences={mysql.differences} />
        </section>
      )}
      <Rules title="当てはまる規則" named={[...ownRow, ...rules]} />
    </aside>
  );
}
