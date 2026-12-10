import { createContext, type ReactNode, useContext } from "react";
import texts from "virtual:ui-texts";
import type { PageClassDiagram } from "../../site/models.ts";
import type { SitePage } from "../../site/pages.ts";
import type { RelationClassDiagram } from "../../site/relations.ts";
import { fill } from "../../site/ui-texts.ts";
import { Diagram } from "../diagram/diagram.tsx";
import { ClassDiagram } from "../relation/class-diagram.tsx";
import { Figure } from "../ui/figure.tsx";

/** The page's further diagrams and class diagrams, which a cell of a section laid side by side may hold. */
export interface PageDiagrams {
  diagrams: NonNullable<SitePage["moreDiagrams"]>;
  classes: PageClassDiagram[];
  /** The classDiagrams of the specification the page's flows draw among their drawings. */
  placed: RelationClassDiagram[];
  onOpen: (viewId: string) => void;
}

export const PageDiagramsContext = createContext<PageDiagrams>({
  diagrams: [],
  classes: [],
  placed: [],
  onOpen: () => undefined,
});

/** The page's further diagram or class diagram with the id, drawn in a cell; undefined when the page has none. */
export function usePageDiagram(id: string): ReactNode {
  const { diagrams, classes, onOpen } = useContext(PageDiagramsContext);
  const diagram = diagrams.find((candidate) => candidate.viewId === id);
  if (diagram) {
    const name = fill(texts.chrome.diagram, { title: diagram.title });
    return (
      <Figure className="more-diagram-card" name={name}>
        <Diagram viewId={id} name={name} onOpen={onOpen} />
      </Figure>
    );
  }
  const found = classes.find((candidate) => candidate.id === id);
  return (
    found && (
      <ClassDiagram
        diagram={{ id: found.id, title: "", source: found.source }}
        name={fill(texts.figure.classDiagram, { title: found.title })}
        classes={found.classes}
      />
    )
  );
}
