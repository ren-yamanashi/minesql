import { type ReactNode, useState } from "react";
import type { PageChooser } from "../../site/compare.ts";
import type { PageNote } from "../../site/flows.ts";
import { Diagram } from "../diagram/diagram.tsx";
import { Figure } from "../ui/figure.tsx";
import { Chooser } from "./chooser.tsx";

interface ChosenDiagramProps {
  viewId: string;
  name: string;
  chooser: PageChooser;
  onOpen: (viewId: string) => void;
  onOpenRelation: (source: string, target: string) => void;
  /** The ends of the relations whose lines open a page. */
  relations: readonly (readonly [string, string])[];
  /** The page's drawings a column may hold, by their ids. */
  drawings: Map<string, ReactNode>;
  /** The notes below the page's drawings, by their ids. */
  notes: Map<string, PageNote[]>;
}

/**
 * The page's diagram, whose elements the reader chooses by clicking them or among the choices below it, and the
 * section of the element chosen; the first element is chosen at first.
 */
export function ChosenDiagram(props: ChosenDiagramProps) {
  const { viewId, name, chooser, onOpen, onOpenRelation, relations, drawings, notes } = props;
  const [chosen, setChosen] = useState(chooser.options[0]?.element ?? "");
  const elements = chooser.options.map((option) => option.element);
  return (
    <>
      <Figure className="diagram-card" name={name}>
        <Diagram
          viewId={viewId}
          name={name}
          onOpen={onOpen}
          onOpenRelation={onOpenRelation}
          relations={relations}
          choice={{ elements, chosen, onChoose: setChosen }}
        />
      </Figure>
      <Chooser chooser={chooser} chosen={chosen} onChoose={setChosen} drawings={drawings} notes={notes} />
    </>
  );
}
