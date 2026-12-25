import { flowHref } from "../../../item/item-href";
import { movesOf } from "../moves";
import { itemsUsedBy, rulesAbout, rulesNamedBy, sourcesOf } from "../related";
import { listOf, model, stepText, type Example } from "../types";
import { ItemList, RuleList, Section } from "./parts";

function Origins({ flowId }: { flowId: string }) {
  // A step may move to several steps of this flow
  const origins = [
    ...new Map(
      movesOf(model)
        .filter((move) => move.to === flowId)
        .map((move) => [`${move.from}/${move.step}`, move]),
    ).values(),
  ];
  if (origins.length === 0) return null;
  return (
    <Section title="この流れへ移ってくる段">
      <ul>
        {origins.map(({ from, step, kind }) => (
          <li key={`${from}-${step}-${kind}`}>
            <a href={flowHref(from, step)}>
              {model.flows[from].name}: {stepText(model.flows[from].steps[step])}
            </a>
          </li>
        ))}
      </ul>
    </Section>
  );
}

function calculation(step: NonNullable<Example["steps"]>[number]): string {
  if (typeof step === "string") return step;
  const { subject, expression, equals, concludes } = step;
  const formula = [expression, equals].filter((part) => part !== undefined).join(" = ");
  return `${subject === undefined ? "" : `${subject}: `}${formula}${concludes === undefined ? "" : ` → ${concludes}`}`;
}

function Examples({ examples }: { examples: Example[] }) {
  return examples.map(({ title = "例", given, steps = [], result }) => (
    <Section key={title} title={title}>
      <p>{given}</p>
      <ol>
        {steps.map(calculation).map((text) => (
          <li key={text}>{text}</li>
        ))}
      </ol>
      <p>結果: {listOf(result).join("。")}</p>
    </Section>
  ));
}

export function FlowPanel({ flowId }: { flowId: string }) {
  const flow = model.flows[flowId];
  const detailed = rulesNamedBy(model, "refines", flowId);
  const facts = [
    { name: "きっかけ", values: listOf(flow.trigger) },
    { name: "対象", values: listOf(flow.target) },
    { name: "求めるもの", values: listOf(flow.yields) },
    { name: "仕様書", values: sourcesOf(model, flowId).map(({ section, lines }) => `「${section}」の節、${lines} 行`) },
  ];
  return (
    <>
      <p className="flows-hint">図の段を押すと、その段の内容と規則をここに表示します</p>
      <dl className="flows-facts">
        {facts
          .filter(({ values }) => values.length > 0)
          .map(({ name, values }) => (
            <div key={name}>
              <dt>{name}</dt>
              <dd>
                {values.map((value) => (
                  <div key={value}>{value}</div>
                ))}
              </dd>
            </div>
          ))}
      </dl>
      <Origins flowId={flowId} />
      {rulesAbout(model, flowId).map((group) => (
        <RuleList key={group.title} {...group} />
      ))}
      <RuleList title="この流れが詳しく書いている規則" rules={detailed.map((rule) => ({ ...rule, flows: [] }))} />
      <RuleList title="使う規則" rules={rulesNamedBy(model, "uses", flowId)} />
      <ItemList items={itemsUsedBy(model, flowId)} />
      <Examples examples={flow.examples ?? []} />
    </>
  );
}
