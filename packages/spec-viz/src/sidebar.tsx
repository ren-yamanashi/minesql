import type { CSSProperties } from "react";
import type { SitePage } from "../site/pages.ts";
import { pageUrl } from "./use-path.ts";
import texts from "virtual:ui-texts";

interface SidebarProps {
  pages: SitePage[];
  current: SitePage;
  navigate: (path: string) => void;
}

export function Sidebar({ pages, current, navigate }: SidebarProps) {
  const [overview, ...modules] = pages;
  const link = (page: SitePage) => (
    <a
      key={page.path}
      href={pageUrl(page.path)}
      className="nav-link"
      aria-current={page.path === current.path ? "page" : undefined}
      style={page.color ? ({ "--dot": page.color } as CSSProperties) : undefined}
      onClick={(event) => {
        event.preventDefault();
        navigate(page.path);
      }}
    >
      {page.color && <span className="nav-dot" aria-hidden />}
      {page.title}
    </a>
  );
  return (
    <nav className="sidebar" aria-label={texts.chrome.pages}>
      {overview && <div className="nav-group">{link(overview)}</div>}
      <div className="nav-group">
        <h2 className="nav-heading">{texts.chrome.modules}</h2>
        {modules.map(link)}
      </div>
    </nav>
  );
}
