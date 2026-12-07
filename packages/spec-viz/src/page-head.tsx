import pages from "virtual:spec-pages";
import texts from "virtual:ui-texts";
import { ancestorPages, type SitePage } from "../site/pages.ts";
import { PageLink, PageTitle } from "./ui/frame.tsx";

interface PageHeadProps {
  page: SitePage;
  navigate: (path: string) => void;
}

/**
 * The page's head: the way back up to the overview through the pages above it, its title, and how to read the diagram
 * at its top (none for a page without one).
 */
export function PageHead({ page, navigate }: PageHeadProps) {
  const hint =
    page.relation?.hint ??
    (page.withoutDiagram ? undefined : page.chooser ? texts.chrome.chooseHint : texts.chrome.overviewHint);
  return (
    <div className="page-head">
      {page.path !== "/" && (
        <PageLink className="breadcrumb" path="/" navigate={navigate}>
          {texts.chrome.overview}
        </PageLink>
      )}
      {ancestorPages(pages, page).map((above) => (
        <PageLink key={above.path} className="breadcrumb" path={above.path} navigate={navigate}>
          {above.title}
        </PageLink>
      ))}
      <PageTitle className="page-title" title={page.title}>
        {page.title}
      </PageTitle>
      {hint && (
        <div className="page-head-text">
          <p className="diagram-hint">{hint}</p>
        </div>
      )}
    </div>
  );
}
