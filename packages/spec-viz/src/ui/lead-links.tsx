import { use } from "react";
import texts from "virtual:ui-texts";
import type { PageLead } from "../../site/pages.ts";
import { fill } from "../../site/ui-texts.ts";
import { OpenOnPageContext } from "../layout/table-pages.ts";
import { drawingAnchor, requestArrival } from "./arrival.ts";
import { PageLink } from "./frame.tsx";

interface LeadLinksProps {
  leads: PageLead[];
  navigate: (path: string) => void;
}

/**
 * The links after a drawing to other pages, drawn as the links to the child pages are: a link to a byte table opens it
 * on its page, and a link to a drawing brings the drawing into view on its page.
 */
export function LeadLinks({ leads, navigate }: LeadLinksProps) {
  const openOnPage = use(OpenOnPageContext);
  return leads.map(({ path, title, to }) => {
    const go = (next: string) => {
      if (to !== undefined && "table" in to && openOnPage) {
        openOnPage(next, to.table);
        return;
      }
      if (to !== undefined && "drawing" in to) requestArrival(drawingAnchor(to.drawing));
      navigate(next);
    };
    const key = to === undefined ? path : `${path} ${"table" in to ? to.table : to.drawing}`;
    return (
      <p className="child-link" key={key}>
        <PageLink path={path} navigate={go}>
          {to === undefined
            ? fill(texts.chrome.child, { title })
            : fill(texts.chrome.lead, { drawing: to.title, title })}
        </PageLink>
      </p>
    );
  });
}
