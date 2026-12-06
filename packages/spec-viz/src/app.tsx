import pages from "virtual:spec-pages";
import type { CSSProperties } from "react";
import { Diagram } from "./diagram/diagram.tsx";
import { Tooltip } from "./diagram/tooltip.tsx";
import { ByteLayouts } from "./layout/byte-layouts.tsx";
import { PageText } from "./page-text.tsx";
import { Sidebar } from "./sidebar.tsx";
import { changePage } from "./transition/zoom.ts";
import { type ChangePath, usePath } from "./use-path.ts";

const pageAt = (path: string) => pages.find((candidate) => candidate.path === path) ?? pages[0];

const changePath: ChangePath = (from, to, show) => {
  const [before, after] = [pageAt(from), pageAt(to)];
  if (before && after) changePage(before, after, show);
  else show();
};

export function App() {
  const [path, navigate] = usePath(changePath);
  const page = pageAt(path);
  if (!page) return null;
  const open = (viewId: string) => {
    const target = pages.find((candidate) => candidate.viewId === viewId);
    if (target) navigate(target.path);
  };
  const accent = { "--accent": page.color ?? "var(--overview-accent)" } as CSSProperties;
  return (
    <div className="site">
      <header className="site-header">
        <a
          className="brand"
          href="/"
          onClick={(event) => {
            event.preventDefault();
            navigate("/");
          }}
        >
          <img className="brand-mark" src="/favicon.svg" alt="" width="24" height="24" />
          <span>MineSQL</span>
          <span className="brand-sub">仕様の図</span>
        </a>
      </header>
      <Sidebar pages={pages} current={page} navigate={navigate} />
      <main className="page" style={accent}>
        <div className="page-head">
          {page.path !== "/" && (
            <a
              className="breadcrumb"
              href="/"
              onClick={(event) => {
                event.preventDefault();
                navigate("/");
              }}
            >
              全体像
            </a>
          )}
          <h1 className="page-title">{page.title}</h1>
          <div className="page-head-text">
            <p className="sources" title={page.sources.map((source) => `docs/specification/${source}`).join("\n")}>
              <code>docs/specification/{page.sources[0]}</code>
              {page.sources.length > 1 && <span>ほか {page.sources.length - 1} 件</span>}
            </p>
            <p className="diagram-hint">
              要素にマウスを載せると説明が出ます。モジュールをクリックすると構成図に移ります
            </p>
          </div>
        </div>
        <section className="diagram-card" aria-label={`${page.title}の図`}>
          <Diagram viewId={page.viewId} onOpen={open} />
        </section>
        {page.layouts && <ByteLayouts groups={page.layouts} />}
        <PageText path={page.path} />
      </main>
      <Tooltip />
    </div>
  );
}
