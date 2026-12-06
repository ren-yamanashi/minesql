import type { CSSProperties } from "react";
import texts from "virtual:ui-texts";
import type { SitePage } from "../site/pages.ts";
import { pageUrl } from "./use-path.ts";

interface SidebarProps {
  pages: SitePage[];
  current: SitePage;
  navigate: (path: string) => void;
  /** Whether the sidebar is shown over the page; below the wide range only, where it is hidden otherwise. */
  open: boolean;
  onClose: () => void;
}

export function Sidebar({ pages, current, navigate, open, onClose }: SidebarProps) {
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
        onClose();
        navigate(page.path);
      }}
    >
      {page.color && <span className="nav-dot" aria-hidden />}
      {page.title}
    </a>
  );
  return (
    <>
      <nav id="sidebar" className="sidebar" aria-label={texts.chrome.pages} data-open={open || undefined}>
        {overview && <div className="nav-group">{link(overview)}</div>}
        <div className="nav-group">
          <h2 className="nav-heading">{texts.chrome.modules}</h2>
          {modules.map(link)}
        </div>
      </nav>
      {open && (
        <button
          type="button"
          className="sidebar-backdrop"
          tabIndex={-1}
          aria-label={texts.sidebar.close}
          onClick={onClose}
        />
      )}
    </>
  );
}
