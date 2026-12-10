import { type ReactNode, useContext } from "react";
import type { PageFlowGroup, PageNote } from "../../site/flows.ts";
import type { LayoutTable } from "../../site/layouts.ts";
import { BandFigure } from "../band/band-figure.tsx";
import { ChoiceTable } from "../choice/choice-table.tsx";
import { Compare } from "../compare/compare.tsx";
import { PageDiagramsContext } from "../compare/page-diagrams.tsx";
import { ClassDiagram } from "../relation/class-diagram.tsx";
import { Formula } from "../formula/formula.tsx";
import { IntervalMap } from "../interval/interval-map.tsx";
import { DiagramBand } from "../layout/byte-layouts.tsx";
import { LinkMap } from "../links/link-map.tsx";
import { Matrix } from "../matrix/matrix.tsx";
import { Prose } from "../prose/prose.tsx";
import { RangeMap } from "../range/range-map.tsx";
import { ScenarioPlayer } from "../scenario/scenario-player.tsx";
import { SequencePlayer } from "../sequence/sequence-player.tsx";
import { SpecTables } from "../spec-table/spec-tables.tsx";
import { StatePlayer } from "../state/state-player.tsx";
import { SyntaxDiagram } from "../syntax/syntax-diagram.tsx";
import { TimelinePlayer } from "../timeline/timeline-player.tsx";
import { TreeDiagram } from "../tree/tree-diagram.tsx";
import { FlowPlayer } from "./flow-player.tsx";

interface Drawing {
  id: string;
  at: number;
  node: ReactNode;
}

/** The drawings of a group of the page's flows, each by its id. The envelopes of the sequence diagrams open `tables`. */
function drawingNodes(group: PageFlowGroup, tables: LayoutTable[]): Drawing[] {
  return [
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
    ...(group.specTables ?? []).map((drawing) => ({
      id: drawing.id,
      at: drawing.at,
      node: <SpecTables drawing={drawing} />,
    })),
    ...(group.prose ?? []).map((prose) => ({ id: prose.id, at: prose.at, node: <Prose prose={prose} /> })),
    ...(group.intervals ?? []).map((interval) => ({
      id: interval.id,
      at: interval.at,
      node: <IntervalMap interval={interval} />,
    })),
    ...(group.links ?? []).map((links) => ({ id: links.id, at: links.at, node: <LinkMap links={links} /> })),
    ...(group.ranges ?? []).map((ranges) => ({ id: ranges.id, at: ranges.at, node: <RangeMap ranges={ranges} /> })),
    ...(group.timelines ?? []).map((timeline) => ({
      id: timeline.id,
      at: timeline.at,
      node: <TimelinePlayer timeline={timeline} />,
    })),
    ...(group.trees ?? []).map((tree) => ({ id: tree.id, at: tree.at, node: <TreeDiagram tree={tree} /> })),
    ...(group.scenarios ?? []).map((scenarios) => ({
      id: scenarios.id,
      at: scenarios.at,
      node: <ScenarioPlayer scenarios={scenarios} />,
    })),
    ...(group.syntax ?? []).map((syntax) => ({
      id: syntax.id,
      at: syntax.at,
      node: <SyntaxDiagram syntax={syntax} />,
    })),
    ...(group.bands ?? []).map((band) => ({ id: band.id, at: band.at, node: <BandFigure band={band} /> })),
    ...(group.matrices ?? []).map((matrix) => ({ id: matrix.id, at: matrix.at, node: <Matrix matrix={matrix} /> })),
    ...(group.byteBands ?? []).map((band) => ({ id: band.id, at: band.at, node: <DiagramBand table={band.table} /> })),
    ...(group.formulas ?? []).map((formula) => ({
      id: formula.id,
      at: formula.at,
      node: <Formula formula={formula} />,
    })),
    ...(group.classes ?? []).map(({ id, at }) => ({ id, at, node: <PlacedClassDiagram id={id} /> })),
  ];
}

/**
 * A class diagram the page draws among its drawings: one of the page's class diagrams of models/ by its file, or a
 * classDiagram of the specification its relation's texts draw by its id, drawn as the details would draw it.
 */
function PlacedClassDiagram({ id }: { id: string }) {
  const { classes, placed } = useContext(PageDiagramsContext);
  const found = classes.find((one) => one.id === id);
  if (found) return <ClassDiagram diagram={{ id, title: found.title, source: found.source }} classes={found.classes} />;
  const shown = placed.find((one) => one.id === id);
  return shown && <ClassDiagram diagram={shown} />;
}

/** The drawings of the page's flow groups by their ids, which a cell of a section laid side by side may hold. */
export function pageDrawings(groups: PageFlowGroup[], tables: LayoutTable[]): Map<string, ReactNode> {
  return new Map(groups.flatMap((group) => drawingNodes(group, tables)).map((drawing) => [drawing.id, drawing.node]));
}

/**
 * The page's drawings a cell of a section laid side by side holds (`held`), all of the page's drawings by id, and the
 * notes below them by id.
 */
export interface HeldDrawings {
  held: Set<string>;
  drawings: Map<string, ReactNode>;
  notes: Map<string, PageNote[]>;
}

/**
 * The drawings of a group of the page's flows, each by its id, in the order the documents write them. The envelopes of
 * the sequence diagrams open the byte tables of `tables`. A drawing a cell of a section laid side by side holds is
 * drawn in that cell only.
 */
export function groupDrawings(
  group: PageFlowGroup,
  tables: LayoutTable[],
  { held, drawings, notes }: HeldDrawings,
): { id: string; node: ReactNode }[] {
  return [
    ...drawingNodes(group, tables).filter((drawing) => !held.has(drawing.id)),
    ...(group.compares ?? []).map((compare) => ({
      id: compare.id,
      at: compare.at,
      node: <Compare compare={compare} drawings={drawings} notes={notes} />,
    })),
  ].sort((a, b) => a.at - b.at);
}
