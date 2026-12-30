import { RuleText } from "../questions/rule-text";
import "../questions/questions.css";
import { places } from "../redo-questions/places";
import { exampleText } from "./example-text";
import { ruleGroups } from "./rule-groups";
import "./rule-list.css";

/** How the bytes of the values of a table are ordered, and its examples, which the text of a rule does not have. */
function RowDetails({ id }: { id: string }) {
  const rule = places.rules.ruleOf(id);
  if (rule?.shape !== "lookup") return null;
  return (
    <>
      {rule.rows.every(({ byteOrder }) => byteOrder === "big") && <p>バイトはビッグエンディアンで並べる</p>}
      {rule.rows
        .flatMap(({ examples = [] }) => examples.map(exampleText))
        .map((text) => (
          <p key={text}>{text}</p>
        ))}
    </>
  );
}

/** The rules that a reader of a layout needs beside its fields. */
export function RuleList({ layout }: { layout: string }) {
  const groups = ruleGroups[layout];
  if (groups === undefined) return null;
  return (
    <section className="redo-layouts-rules">
      <h2>細かい規則</h2>
      {groups.map(({ title, rules }) => (
        <section key={title ?? ""}>
          {title !== undefined && <h3>{title}</h3>}
          {rules.map(({ id, part }) => (
            <div key={id} className="redo-layouts-rule">
              <RuleText id={id} part={part} rules={places.rules} />
              <RowDetails id={id} />
            </div>
          ))}
        </section>
      ))}
    </section>
  );
}
