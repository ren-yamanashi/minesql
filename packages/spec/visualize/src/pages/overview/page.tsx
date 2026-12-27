import { useRoute } from "../../route/route";
import { bytesOf } from "./bytes";
import { BytesLevel } from "./bytes-level";
import { NodeLevel } from "./node-level";
import { nodeHref, placeOf } from "./place";
import { kindOf, sampleTree } from "./sample";
import { TreeLevel } from "./tree-level";
import "./overview.css";

export default function OverviewPage() {
  const route = useRoute();
  const { node, steps } = placeOf(route);
  const trail = [
    { title: "ツリー全体", href: nodeHref(route) },
    ...(node === undefined
      ? []
      : [
          { title: `${kindOf(sampleTree, node)} (ページ ${node.page})`, href: nodeHref(route, node.id) },
          ...steps.map((step, at) => ({
            title: bytesOf(step, node).title,
            href: nodeHref(route, node.id, steps.slice(0, at + 1)),
          })),
        ]),
  ];
  const last = steps.at(-1);
  return (
    <div className="overview">
      <nav className="overview-trail" aria-label="見ている場所">
        {trail.map(({ title, href }, at) => (
          <a key={href} href={href} aria-current={at === trail.length - 1 ? "page" : undefined}>
            {title}
          </a>
        ))}
      </nav>
      {node === undefined ? (
        <TreeLevel />
      ) : last === undefined ? (
        <NodeLevel node={node} />
      ) : (
        <BytesLevel node={node} steps={steps} bytes={bytesOf(last, node)} />
      )}
    </div>
  );
}
