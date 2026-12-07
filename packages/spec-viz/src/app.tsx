import pages from "virtual:spec-pages";
import { type CSSProperties, useState } from "react";
import texts from "virtual:ui-texts";
import { fill } from "../site/ui-texts.ts";
import { Diagram } from "./diagram/diagram.tsx";
import { MoreDiagrams } from "./diagram/more-diagrams.tsx";
import { ProcessFlows } from "./flow/process-flows.tsx";
import { JoinProvider } from "./join/join-context.tsx";
import { ByteLayouts } from "./layout/byte-layouts.tsx";
import { PageText } from "./page-text.tsx";
import { References } from "./references/references.tsx";
import { RelationPage } from "./relation/relation-page.tsx";
import { SchemeButton } from "./scheme/scheme-button.tsx";
import { Sidebar, sidebarId } from "./sidebar.tsx";
import { changePage } from "./transition/zoom.ts";
import { DrawerToggle } from "./ui/drawer.tsx";
import { Figure } from "./ui/figure.tsx";
import { PageLink, PageTitle, SkipLink } from "./ui/frame.tsx";
import { Tooltip } from "./ui/tooltip.tsx";
import { type ChangePath, usePath } from "./use-path.ts";

const pageAt = (path: string) => pages.find((candidate) => candidate.path === path) ?? pages[0];

const relations = pages.flatMap((page) => (page.relation ? [page.relation.ends] : []));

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
  const name = fill(texts.chrome.diagram, { title: page.title });
  return (
    <div className="site">
      <SkipLink />
      <header className="site-header">
        <DrawerToggle drawer={sidebarId} open={sidebarOpen} onToggle={() => setSidebarOpen((shown) => !shown)} />
        <PageLink
          className="brand"
          path="/"
          navigate={(to) => {
            setSidebarOpen(false);
            navigate(to);
          }}
        >
          <img className="brand-mark" src={`${import.meta.env.BASE_URL}favicon.svg`} alt="" width="24" height="24" />
          <span>MineSQL</span>
          <span className="brand-sub">Spec</span>
        </PageLink>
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
            <PageLink className="breadcrumb" path="/" navigate={navigate}>
              {texts.chrome.overview}
            </PageLink>
          )}
          <PageTitle className="page-title" title={page.title}>
            {page.title}
          </PageTitle>
          <div className="page-head-text">
            <p className="diagram-hint">{page.relation?.hint ?? texts.chrome.overviewHint}</p>
          </div>
        </div>
        {page.purpose && <p className="page-purpose">{page.purpose}</p>}
        {page.relation ? (
          <RelationPage key={page.path} relation={page.relation} onOpenOverview={() => navigate("/")} />
        ) : (
          <Figure className="diagram-card" name={name}>
            <Diagram
              viewId={page.viewId}
              name={name}
              onOpen={open}
              onOpenRelation={openRelation}
              relations={relations}
            />
          </Figure>
        )}
        {(page.moreDiagrams || page.classes) && (
          <MoreDiagrams
            diagrams={page.moreDiagrams ?? []}
            classes={page.classes ?? []}
            first={page.viewId}
            onOpen={open}
          />
        )}
        {(page.flows || page.mainFlow) && (
          <JoinProvider key={page.path} joins={(page.flows ?? []).flatMap((group) => group.joins ?? [])}>
            <ProcessFlows groups={page.flows ?? []} main={page.mainFlow} layouts={page.layouts ?? []} />
          </JoinProvider>
        )}
        {page.layouts && <ByteLayouts groups={page.layouts} />}
        <PageText path={page.path} />
        {page.references && <References lists={page.references} />}
      </main>
      <Tooltip />
    </div>
  );
}
