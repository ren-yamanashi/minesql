import pages from "virtual:spec-pages";
import texts from "virtual:ui-texts";
import { ancestorPages, type SitePage } from "../site/pages.ts";
import { PageLink, PageTitle } from "./ui/frame.tsx";

interface PageHeadProps {
  page: SitePage;
  navigate: (path: string) => void;
}

/** The page's head: the way back up to the overview through the pages above it, and its title. */
export function PageHead({ page, navigate }: PageHeadProps) {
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
    </div>
  );
}
