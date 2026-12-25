import type { Duty } from "./duties";
import { ItemLinks } from "./item/item-links";

export function DutyFacts({ duty }: { duty: Duty }) {
  const facts = [
    ...(duty.on === undefined ? [] : [{ name: "場面", text: duty.on }]),
    ...duty.cases.map((item) => ({ name: item.when, text: item.results.join("、") })),
    ...duty.reasons,
    ...duty.quantities.map((text) => ({ name: "数量", text })),
    ...duty.owners.map((owner) => ({ name: "担い手", text: `${owner.name} (${owner.target})` })),
    ...duty.records.map((text) => ({ name: "決定の記録", text })),
  ];
  if (facts.length === 0) return null;
  return (
    <dl className="overview-facts">
      {facts.map((fact) => (
        <div key={`${fact.name} ${fact.text}`}>
          <dt>{fact.name}</dt>
          <dd>{fact.text}</dd>
        </div>
      ))}
    </dl>
  );
}

export function DutyDetail({ duty }: { duty: Duty }) {
  return (
    <div className="overview-detail">
      <DutyFacts duty={duty} />
      {duty.refs.length > 0 && (
        <>
          <p className="overview-detail-lead">関係する項目 (押すとその項目のページへ移る)</p>
          <ItemLinks refs={duty.refs} />
        </>
      )}
      <p className="overview-source">仕様書の{duty.source}</p>
    </div>
  );
}
