import type { ComponentType } from "react";

const documents = import.meta.glob<ComponentType>("../pages/*.md", { eager: true, import: "default" });

/** The text of the page (`pages/index.md` for the overview, `pages/<slug>.md` for a module), below the diagram. */
export function PageText({ path }: { path: string }) {
  const Text = documents[`../pages/${path === "/" ? "index" : path.slice(1)}.md`];
  return Text ? (
    <article className="prose">
      <Text />
    </article>
  ) : null;
}
