import { Fragment } from "react";
import texts from "virtual:ui-texts";
import type { MainFlow, PageFlowGroup, PageNote } from "../../site/flows.ts";
import type { LayoutGroup, LayoutTable } from "../../site/layouts.ts";
import { BandFigure } from "../band/band-figure.tsx";
import { ChoiceTable } from "../choice/choice-table.tsx";
import { IntervalMap } from "../interval/interval-map.tsx";
import { LinkMap } from "../links/link-map.tsx";
import { RangeMap } from "../range/range-map.tsx";
import { InlineText } from "../relation/spec-markdown.tsx";
import { ScenarioPlayer } from "../scenario/scenario-player.tsx";
import { SequencePlayer } from "../sequence/sequence-player.tsx";
import { StatePlayer } from "../state/state-player.tsx";
import { TreeDiagram } from "../tree/tree-diagram.tsx";
import { Section } from "../ui/section.tsx";
import { FlowPlayer } from "./flow-player.tsx";

interface ProcessFlowsProps {
  groups: PageFlowGroup[];
  /** The diagram drawn first under its heading, before `groups` under the heading of the others. */
  main?: MainFlow | undefined;
  layouts: LayoutGroup[];
}

/**
 * The flowcharts and the sequence diagrams of the page's 処理の流れ, and the state diagrams, the tables the reader picks
 * a row of, the interval diagrams of its documents and the drawings of links, the drawings of ranges and the trees of
 * its models, in the order the documents write them, each followed by the items of the specification noted below it,
 * grouped by the storage engine's parts. The scenarios of models/ are played in the same order. The envelopes of the
 * sequence diagrams open the page's byte tables.
 */
export function ProcessFlows({ groups, main, layouts }: ProcessFlowsProps) {
  const tables = layouts.flatMap((group) => group.tables);
  return (
    <Section className="flows" heading={texts.flows.heading} hint={texts.flows.hint}>
      {main ? (
        <>
          <Section className="flow-stage flow-stage-main" heading={main.heading} headingClassName="flow-stage-heading">
            <Group group={main.group} tables={tables} />
          </Section>
          {groups.length > 0 && (
            <Section className="flow-stage" heading={main.restHeading} headingClassName="flow-stage-heading">
              {groups.map((group) => (
                <Group key={group.part ?? ""} group={group} tables={tables} />
              ))}
            </Section>
          )}
        </>
      ) : (
        groups.map((group) => <Group key={group.part ?? ""} group={group} tables={tables} />)
      )}
    </Section>
  );
}

function Group({ group, tables }: { group: PageFlowGroup; tables: LayoutTable[] }) {
  const diagrams = [
    ...group.flows.map((flow) => ({ id: flow.id, at: flow.at, node: <FlowPlayer flow={flow} /> })),
    ...(group.sequences ?? []).map((sequence) => ({
      id: sequence.id,
      at: sequence.at,
      node: <SequencePlayer sequence={sequence} tables={tables} />,
    })),
    ...(group.states ?? []).map((diagram) => ({
      id: diagram.id,
      at: diagram.at,
      node: <StatePlayer diagram={diagram} />,
    })),
    ...(group.choices ?? []).map((table) => ({ id: table.id, at: table.at, node: <ChoiceTable table={table} /> })),
    ...(group.intervals ?? []).map((interval) => ({
      id: interval.id,
      at: interval.at,
      node: <IntervalMap interval={interval} />,
    })),
    ...(group.links ?? []).map((links) => ({ id: links.id, at: links.at, node: <LinkMap links={links} /> })),
    ...(group.ranges ?? []).map((ranges) => ({ id: ranges.id, at: ranges.at, node: <RangeMap ranges={ranges} /> })),
    ...(group.trees ?? []).map((tree) => ({ id: tree.id, at: tree.at, node: <TreeDiagram tree={tree} /> })),
    ...(group.scenarios ?? []).map((scenarios) => ({
      id: scenarios.id,
      at: scenarios.at,
      node: <ScenarioPlayer scenarios={scenarios} />,
    })),
    ...(group.bands ?? []).map((band) => ({ id: band.id, at: band.at, node: <BandFigure band={band} /> })),
  ]
    .sort((a, b) => a.at - b.at)
    .map(({ id, node }) => {
      const notes = group.notes?.[id];
      return (
        <Fragment key={id}>
          {node}
          {notes && <Notes notes={notes} className="flow-notes" />}
        </Fragment>
      );
    });
  return group.part ? (
    <Section className="flow-group" heading={group.part} headingClassName="flow-part">
      {diagrams}
    </Section>
  ) : (
    <div className="flow-group">{diagrams}</div>
  );
}

function Notes({ notes, className }: { notes: PageNote[]; className?: string }) {
  return (
    <ul className={className}>
      {notes.map((note) => (
        <li key={note.text}>
          <InlineText text={note.text} />
          {note.children.length > 0 && <Notes notes={note.children} />}
        </li>
      ))}
    </ul>
  );
}
