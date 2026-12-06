import type { SitePage } from "../../site/pages.ts";
import { Diagram } from "./diagram.tsx";

interface MoreDiagramsProps {
  diagrams: NonNullable<SitePage["moreDiagrams"]>;
  onOpen: (viewId: string) => void;
}

/** The module's further diagrams below its first one, each under its title. */
export function MoreDiagrams({ diagrams, onOpen }: MoreDiagramsProps) {
  return diagrams.map(({ viewId, title }) => (
    <section className="more-diagram" key={viewId} aria-labelledby={`${viewId}-heading`}>
      <h2 id={`${viewId}-heading`} className="more-diagram-heading">
        {title}
      </h2>
      {/* Not a diagram-card: the view transition between the pages moves the module's first diagram only. */}
      <div className="more-diagram-card">
        <Diagram viewId={viewId} onOpen={onOpen} />
      </div>
    </section>
  ));
}
