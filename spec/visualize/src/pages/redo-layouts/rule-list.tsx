import { inModule, models, REDO } from "../../model/model";
import { href } from "../../route/route";
import type { Layout } from "../layouts/layout-model";
import { remarksOf } from "../questions/rule-lines";
import { RuleText } from "../questions/rule-text";
import "../questions/questions.css";
import { places } from "../redo-questions/places";
import type { Lookup } from "../rules/model";
import { LookupFigure } from "../rules/tables";
import "../rules/figures.css";
import "../rules/tables.css";
import { exampleText } from "./example-text";
import { ruleGroups } from "./rule-groups";
import "./rule-list.css";

/** A whole table as a table, since its lines would say the headings of the columns again in every row. */
function WholeTable({ rule }: { rule: Lookup & { id: string } }) {
  const examples = rule.rows.flatMap((row) => (row.examples ?? []).map(exampleText));
  return (
    <>
      <LookupFigure rule={rule} />
      {[...remarksOf(rule), ...examples].map((text) => (
        <p key={text}>{text}</p>
      ))}
      <a href={places.rules.hrefOf(rule.id)}>もとの規則</a>
    </>
  );
}

function OneRule({ id, part }: { id: string; part?: string }) {
  const rule = places.rules.ruleOf(id);
  if (rule?.shape === "lookup" && part === undefined) return <WholeTable rule={rule} />;
  return <RuleText id={id} part={part} rules={places.rules} />;
}

function LayoutInWords({ id }: { id: string }) {
  const { name, fields } = (models[REDO].layouts as unknown as Record<string, Layout>)[id];
  return (
    <>
      <p>
        {name} → {fields.map((field) => field.name).join("、")}の順に並ぶ
      </p>
      {fields.map(
        (field) => field.meaning !== undefined && <p key={field.name}>{`${field.name}: ${field.meaning}`}</p>,
      )}
      <a href={href("model", { item: inModule(REDO, `layouts.${id}`) })}>もとの配置</a>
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
      {groups.map(({ title, layouts = [], rules }) => (
        <section key={title ?? ""}>
          {title !== undefined && <h3>{title}</h3>}
          {layouts.map((id) => (
            <div key={id} className="redo-layouts-rule">
              <LayoutInWords id={id} />
            </div>
          ))}
          {rules.map(({ id, part }) => (
            <div key={id} className="redo-layouts-rule">
              <OneRule id={id} part={part} />
            </div>
          ))}
        </section>
      ))}
    </section>
  );
}
