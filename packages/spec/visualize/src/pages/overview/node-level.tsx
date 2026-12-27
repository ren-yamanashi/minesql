import { type ReactNode, useId } from "react";
import { useRoute } from "../../route/route";
import { chainOf, FIRST_HEAP_NUMBER, type NodePage, type RecordName } from "../operate/node/node-page";
import type { TreeNode } from "../operate/tree";
import { PartLabel } from "./hint";
import { nodeHref, type Step } from "./place";
import { keyText, nodePageOf, sampleTree } from "./sample";

const LEFT = 16;
const STEP = 112;
const BOX = { width: 84, height: 42 };
const HEADER_TOP = 30;
const SLOT_TOP = 158;
const LIST_TOP = 278;
const HEAP_TOP = 382;
const WIDTH = 1000;
const HEIGHT = 486;

const DIRECTIONS = { left: "左", right: "右", none: "方向なし" };

const isEnd = (name: RecordName): name is "infimum" | "supremum" => typeof name === "string";

const stepOf = (name: RecordName): Step =>
  isEnd(name)
    ? { kind: "field", name: name === "infimum" ? "下端レコード" : "上端レコード" }
    : { kind: "record", name: String(name) };

const labelOf = (name: RecordName): string =>
  name === "infimum" ? "下端レコード" : name === "supremum" ? "上端レコード" : keyText(name);

type PartProps = { x: number; y: number; width: number; height?: number; href?: string; kind?: string };

/** A box of the page, which is a link when its bytes can be looked into. */
function Part({ x, y, width, height = BOX.height, href, kind = "", children }: PartProps & { children: ReactNode }) {
  return (
    <a className={`overview-part ${kind}${href === undefined ? "" : " is-open"}`} href={href}>
      <g transform={`translate(${x} ${y})`}>
        <rect width={width} height={height} rx="4" />
        {children}
      </g>
    </a>
  );
}

const pageOf = (id: string | undefined): string => {
  const node = sampleTree.nodes.find((one) => one.id === id);
  return node === undefined ? "無し" : `ページ ${node.page}`;
};

function Headers({ node, page, hrefOf }: { node: TreeNode; page: NodePage; hrefOf: (step: Step) => string }) {
  const previous = sampleTree.nodes.find(({ next }) => next === node.id);
  const values = [
    ["レベル", String(node.level)],
    ["レコード数", String(page.count)],
    ["スロット数", String(page.slots.length)],
    ["挿入の方向", DIRECTIONS[page.direction]],
  ];
  return (
    <>
      <PartLabel x={LEFT} y={HEADER_TOP - 15} part="ファイルヘッダー" />
      <Part x={LEFT} y={HEADER_TOP} width={290} height={62}>
        <text x="12" y="25">
          前のノード: {pageOf(previous?.id)}
        </text>
        <text x="12" y="47">
          次のノード: {pageOf(node.next)}
        </text>
      </Part>
      <PartLabel x={LEFT + 310} y={HEADER_TOP - 15} part="ページヘッダー" />
      <Part
        x={LEFT + 310}
        y={HEADER_TOP}
        width={WIDTH - 2 * LEFT - 310}
        height={62}
        href={hrefOf({ kind: "layout", name: "page-header" })}
      >
        {values.map(([name, value], at) => (
          <text key={name} x={12 + at * 130} y="25">
            {name}: {value}
          </text>
        ))}
        <text x="12" y="47">
          ほかに、空き領域の先頭、削除で空いたレコードのリストの先頭、最後の挿入位置など
        </text>
      </Part>
    </>
  );
}

function Directory({ page, chain, href }: { page: NodePage; chain: RecordName[]; href: string }) {
  const places = page.slots.map(({ owner }) => chain.indexOf(owner));
  return (
    <>
      <PartLabel x={LEFT} y={SLOT_TOP - 15} part="ページディレクトリ" />
      <PartLabel x={LEFT + BOX.width + 6} y={SLOT_TOP + BOX.height / 2} part="スロット" isMark />
      {page.slots.map(({ owned }, at) => {
        const x = LEFT + places[at] * STEP;
        const first = LEFT + (at === 0 ? 0 : places[at - 1] + 1) * STEP;
        const middle = x + BOX.width / 2;
        return (
          <g key={at}>
            <Part x={x} y={SLOT_TOP} width={BOX.width} href={href}>
              <text className="is-middle" x={BOX.width / 2} y="18">
                スロット {at}
              </text>
              <text className="is-middle" x={BOX.width / 2} y="34">
                {owned} 個
              </text>
            </Part>
            <path className="overview-line" d={`M ${middle} ${SLOT_TOP + BOX.height} V ${LIST_TOP - 42}`} />
            <path className="overview-line" d={`M ${first} ${LIST_TOP - 33} v -9 H ${x + BOX.width} v 9`} />
          </g>
        );
      })}
    </>
  );
}

function List({ chain, hrefOf, arrow }: { chain: RecordName[]; hrefOf: (step: Step) => string; arrow: string }) {
  return (
    <>
      <PartLabel x={LEFT} y={LIST_TOP - 15} part="レコードのリスト" />
      {chain.map((name, at) => (
        <g key={name}>
          <Part
            x={LEFT + at * STEP}
            y={LIST_TOP}
            width={BOX.width}
            href={hrefOf(stepOf(name))}
            kind={isEnd(name) ? "is-end" : "is-record"}
          >
            <text className="is-middle" x={BOX.width / 2} y="26">
              {labelOf(name)}
            </text>
          </Part>
          {isEnd(name) && (
            <PartLabel
              x={LEFT + at * STEP + BOX.width / 2}
              y={LIST_TOP + BOX.height + 14}
              part={name === "infimum" ? "下端レコード" : "上端レコード"}
              isMark
              isCentered
            />
          )}
          {at < chain.length - 1 && (
            <path
              className="overview-line"
              d={`M ${LEFT + at * STEP + BOX.width} ${LIST_TOP + BOX.height / 2} h ${STEP - BOX.width - 2}`}
              markerEnd={arrow}
            />
          )}
        </g>
      ))}
    </>
  );
}

function Heap({ page, arrow }: { page: NodePage; arrow: string }) {
  const { records, allocated, free } = page;
  const freeAt = LEFT + allocated * STEP;
  const trailer = 110;
  return (
    <>
      <PartLabel x={LEFT} y={HEAP_TOP - 15} part="レコードの領域" />
      {Array.from({ length: allocated }, (_, at) => {
        const record = records.find(({ heapNumber }) => heapNumber === at + FIRST_HEAP_NUMBER);
        return (
          <Part
            key={at}
            x={LEFT + at * STEP}
            y={HEAP_TOP}
            width={STEP}
            kind={record === undefined ? "is-removed" : "is-record"}
          >
            <text className="is-middle" x={STEP / 2} y="26">
              {record === undefined ? "消した跡" : keyText(record.key)}
            </text>
          </Part>
        );
      })}
      {free.length > 0 && (
        <>
          <path
            className="overview-line"
            d={`M ${LEFT + (free[0] - FIRST_HEAP_NUMBER + 0.5) * STEP} ${HEAP_TOP + BOX.height + 28} v -24`}
            markerEnd={arrow}
          />
          <PartLabel x={LEFT + 60} y={HEAP_TOP + BOX.height + 41} part="削除で空いたレコードのリスト" />
        </>
      )}
      <PartLabel x={freeAt + 12} y={HEAP_TOP - 15} part="空き領域" />
      <Part x={freeAt} y={HEAP_TOP} width={WIDTH - LEFT - freeAt - trailer - 12} kind="is-unused">
        {null}
      </Part>
      <PartLabel x={WIDTH - LEFT - trailer} y={HEAP_TOP - 15} part="トレーラー" />
      <Part x={WIDTH - LEFT - trailer} y={HEAP_TOP} width={trailer}>
        {null}
      </Part>
    </>
  );
}

export function NodeLevel({ node }: { node: TreeNode }) {
  const id = useId();
  const route = useRoute();
  const page = nodePageOf(node);
  const chain = chainOf(page);
  const arrow = `url(#${id})`;
  const hrefOf = (step: Step): string => nodeHref(route, node.id, [step]);
  return (
    <>
      <p className="overview-lead">
        1 つのノードは 1 ページ (16 KB) を使う。青い枠の部品を押すと、そのバイトの並びを見られる。
        <a href={hrefOf({ kind: "layout", name: "page" })}>ページ全体のバイトの並びを見る</a>
      </p>
      <svg className="overview-figure is-node" viewBox={`0 0 ${WIDTH} ${HEIGHT}`} aria-label="ノードの中">
        <defs>
          <marker id={id} viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto">
            <path d="M 0 0 L 8 4 L 0 8 z" />
          </marker>
        </defs>
        <Headers node={node} page={page} hrefOf={hrefOf} />
        <Directory page={page} chain={chain} href={hrefOf({ kind: "directory", name: "" })} />
        <List chain={chain} hrefOf={hrefOf} arrow={arrow} />
        <Heap page={page} arrow={arrow} />
      </svg>
    </>
  );
}
