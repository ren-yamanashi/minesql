import pages from "virtual:spec-pages";
import { type CSSProperties, useState } from "react";
import texts from "virtual:ui-texts";
import { fill } from "../site/ui-texts.ts";
import { Diagram } from "./diagram/diagram.tsx";
import { MoreDiagrams } from "./diagram/more-diagrams.tsx";
import { Tooltip } from "./diagram/tooltip.tsx";
import { ProcessFlows } from "./flow/process-flows.tsx";
import { ByteLayouts } from "./layout/byte-layouts.tsx";
import { PageText } from "./page-text.tsx";
import { RelationPage } from "./relation/relation-page.tsx";
import { SchemeButton } from "./scheme/scheme-button.tsx";
import { Sidebar } from "./sidebar.tsx";
import { changePage } from "./transition/zoom.ts";
import { type ChangePath, pageUrl, usePath } from "./use-path.ts";

const pageAt = (path: string) => pages.find((candidate) => candidate.path === path) ?? pages[0];

const changePath: ChangePath = (from, to, show) => {
  const [before, after] = [pageAt(from), pageAt(to)];
  if (before && after) changePage(before, after, show);
  else show();
};

export function App() {
  const [path, navigate] = usePath(changePath);
  const [sidebarOpen, setSidebarOpen] = useState(false);
  const page = pageAt(path);
  if (!page) return null;
  const open = (viewId: string) => {
    const target = pages.find((candidate) => candidate.viewId === viewId);
    if (target) navigate(target.path);
  };
  const openRelation = (source: string, target: string) => {
    const relation = pages.find(
      ({ relation: shown }) => shown && [source, target].every((end) => shown.ends.includes(end)),
    );
    if (relation) navigate(relation.path);
  };
  const accent = { "--accent": page.color ?? "var(--overview-accent)" } as CSSProperties;
  return (
    <div className="site">
      <header className="site-header">
        <button
          type="button"
          className="sidebar-toggle"
          aria-controls="sidebar"
          aria-expanded={sidebarOpen}
          aria-label={sidebarOpen ? texts.sidebar.close : texts.sidebar.open}
          onClick={() => setSidebarOpen((shown) => !shown)}
        >
          <span className="sidebar-toggle-icon" aria-hidden />
        </button>
        <a
          className="brand"
          href={pageUrl("/")}
          onClick={(event) => {
            event.preventDefault();
            setSidebarOpen(false);
            navigate("/");
          }}
        >
          <img className="brand-mark" src={`${import.meta.env.BASE_URL}favicon.svg`} alt="" width="24" height="24" />
          <span>MineSQL</span>
          <span className="brand-sub">Spec</span>
        </a>
        <SchemeButton />
      </header>
      <Sidebar
        pages={pages}
        current={page}
        navigate={navigate}
        open={sidebarOpen}
        onClose={() => setSidebarOpen(false)}
      />
      <main className="page" style={accent}>
        <div className="page-head">
          {page.path !== "/" && (
            <a
              className="breadcrumb"
              href={pageUrl("/")}
              onClick={(event) => {
                event.preventDefault();
                navigate("/");
              }}
            >
              {texts.chrome.overview}
            </a>
          )}
          <h1 className="page-title">{page.title}</h1>
          <div className="page-head-text">
            <p className="diagram-hint">{page.relation?.hint ?? texts.chrome.overviewHint}</p>
          </div>
        </div>
        {page.purpose && <p className="page-purpose">{page.purpose}</p>}
        {page.relation ? (
          <RelationPage key={page.path} relation={page.relation} onOpenOverview={() => navigate("/")} />
        ) : (
          <section className="diagram-card" aria-label={fill(texts.chrome.diagram, { title: page.title })}>
            <Diagram viewId={page.viewId} onOpen={open} onOpenRelation={openRelation} />
          </section>
        )}
        {page.moreDiagrams && <MoreDiagrams diagrams={page.moreDiagrams} onOpen={open} />}
        {(page.flows || page.mainFlow) && (
          <ProcessFlows key={page.path} groups={page.flows ?? []} main={page.mainFlow} layouts={page.layouts ?? []} />
        )}
        {page.layouts && <ByteLayouts groups={page.layouts} />}
        <PageText path={page.path} />
      </main>
      <Tooltip />
    </div>
  );
}
