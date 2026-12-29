import { useId } from "react";
import { href, useRoute } from "../../route/route";
import { FEWEST_OWNED } from "../operate/node/node-delete";
import { MOST_OWNED } from "../operate/node/node-insert";
import { chainOf, type NodePage } from "../operate/node/node-page";
import { splitExample } from "../operate/node/node-run";
import type { TreeNode } from "../operate/tree";
import { Explained, PartLabel } from "./hint";
import { BOX, columnOf, LIST_TOP, PAD, partBox, SLOT_TOP, strip } from "./node-figure";
import { Part } from "./part";
import { nodeHref, type Step } from "./place";
import { isEnd, labelOf, stepOf } from "./record-names";
import { MIN_KEY, nodePageOf } from "./sample";

const WIDTH = 1120;
const HEIGHT = 640;
const RULER = 72;

type HrefOf = (step: Step) => string;

/** The page as one line of its parts, under a ruler that tells how long it is. */
function Strip({ hrefOf, arrow }: { hrefOf: HrefOf; arrow: string }) {
  return (
    <>
      <path className="overview-line" d={`M 2 ${RULER} H ${WIDTH - 2}`} markerStart={arrow} markerEnd={arrow} />
      <a className="overview-ruler" href={href("layouts", { layout: "page" })}>
        <rect x={WIDTH / 2 - 90} y={RULER - 14} width="180" height="28" />
        <text className="is-middle" x={WIDTH / 2} y={RULER + 5}>
          1 ページ = 16 KB
        </text>
      </a>
      {strip.map(({ name, step, box }) => (
        <Explained key={name} part={name}>
          <Part {...box} href={step && hrefOf(step)} kind={name === "空き領域" ? "is-unused" : ""}>
            <text className="is-middle" x={box.width / 2} y={box.height / 2 + 5}>
              {name}
            </text>
          </Part>
        </Explained>
      ))}
    </>
  );
}

/** The surfaces that lead from the parts of the page to the list of its records and to its slots. */
function Drawn({ count }: { count: number }) {
  const left = columnOf(0) - PAD.side;
  const right = columnOf(count - 1) + BOX.width + PAD.side;
  const [first, last, directory] = [partBox("下端レコード"), partBox("レコードの領域"), partBox("ページディレクトリ")];
  const bottom = first.y + first.height;
  const list = [LIST_TOP - PAD.top, LIST_TOP + BOX.height + PAD.bottom];
  const slots = [SLOT_TOP - PAD.top, SLOT_TOP + BOX.height + PAD.bottom];
  const end = directory.x + directory.width;
  return (
    <>
      <path
        className="overview-drawn"
        d={`M ${first.x} ${bottom} H ${last.x + last.width} L ${right} ${list[0]} V ${list[1]} H ${left} V ${list[0]} z`}
      />
      <path
        className="overview-drawn"
        d={`M ${directory.x} ${bottom} H ${end} V ${slots[1]} H ${left} V ${slots[0]} H ${directory.x} z`}
      />
    </>
  );
}

/** The records that the page header points at: the one inserted last, and the first of the removed ones. */
function Pointed({ page, hrefOf, arrow }: { page: NodePage; hrefOf: HrefOf; arrow: string }) {
  const { x, y, width, height } = partBox("ページヘッダー");
  const chain = chainOf(page);
  const line = (from: number, by: number, to: number) =>
    `M ${from} ${y + height} V ${by} H ${to + BOX.width / 2} V ${LIST_TOP - 2}`;
  return (
    <>
      {page.free.length > 0 && (
        <>
          <Part
            x={columnOf(chain.length)}
            y={LIST_TOP}
            {...BOX}
            href={hrefOf({ kind: "field", name: "レコードの領域" })}
            kind="is-removed"
          >
            <text className="is-middle" x={BOX.width / 2} y={BOX.height / 2 + 5}>
              削除で空き
            </text>
          </Part>
          <path className="overview-line" d={line(x + width - 20, 194, columnOf(chain.length))} markerEnd={arrow} />
          <text x={x + width - 10} y="189">
            削除で空いたレコードのリストの先頭
          </text>
        </>
      )}
      {page.lastInsert !== undefined && (
        <>
          <path
            className="overview-line"
            d={line(x + 20, 226, columnOf(chain.indexOf(page.lastInsert)))}
            markerEnd={arrow}
          />
          <text x={x + 30} y="221">
            最後の挿入位置
          </text>
        </>
      )}
    </>
  );
}

function List({ page, hrefOf, arrow }: { page: NodePage; hrefOf: HrefOf; arrow: string }) {
  const chain = chainOf(page);
  const middle = LIST_TOP + BOX.height / 2;
  return (
    <>
      <PartLabel x={0} y={middle} part="レコードのリスト" />
      {chain.map((name, at) => (
        <g key={name}>
          <Part
            x={columnOf(at)}
            y={LIST_TOP}
            {...BOX}
            href={isEnd(name) ? undefined : hrefOf(stepOf(name))}
            kind={isEnd(name) ? "is-end" : "is-record"}
          >
            <text className="is-middle" x={BOX.width / 2} y={BOX.height / 2 + 5}>
              {labelOf(name)}
            </text>
          </Part>
          {name === MIN_KEY && (
            <PartLabel x={columnOf(at) + BOX.width / 2} y={LIST_TOP + BOX.height + 24} part="最小" isMark isCentered />
          )}
          {at < chain.length - 1 && (
            <path
              className="overview-line"
              d={`M ${columnOf(at) + BOX.width} ${middle} H ${columnOf(at + 1) - 2}`}
              markerEnd={arrow}
            />
          )}
        </g>
      ))}
    </>
  );
}

/** The left and the right end of the records that the slot owns. */
function spanOf(page: NodePage, { owner, owned }: NodePage["slots"][number]): [number, number] {
  const last = chainOf(page).indexOf(owner);
  return [columnOf(last - owned + 1) - 6, columnOf(last) + BOX.width + 6];
}

/** Joins each slot with all the records it owns, since its arrow leads only to the last of them. */
const Owned = ({ page }: { page: NodePage }) =>
  page.slots.map((slot, at) => {
    const [left, right] = spanOf(page, slot);
    const top = LIST_TOP - 8;
    return (
      <rect key={at} className="overview-band" x={left} y={top} width={right - left} height={SLOT_TOP - top} rx="6" />
    );
  });

function Slots({ page, arrow }: { page: NodePage; arrow: string }) {
  return (
    <>
      <PartLabel x={0} y={SLOT_TOP + BOX.height / 2} part="スロット" />
      {page.slots.map((slot, at) => {
        const [left, right] = spanOf(page, slot);
        const middle = (right - left) / 2;
        const pointer = right - 6 - BOX.width / 2;
        return (
          <g key={at}>
            <Part x={left} y={SLOT_TOP} width={right - left} height={BOX.height}>
              <text className="is-middle" x={middle} y={BOX.height / 2 - 6}>
                スロット {at}
              </text>
              <text className="is-middle" x={middle} y={BOX.height / 2 + 16}>
                {slot.owned} 個を所有する{at > 0 && ` (1〜${MOST_OWNED} 個)`}
              </text>
            </Part>
            <path
              className="overview-line"
              d={`M ${pointer} ${SLOT_TOP} V ${LIST_TOP + BOX.height + 2}`}
              markerEnd={arrow}
            />
            {slot.owned > 1 && (
              <text className="is-right" x={pointer - 10} y={(LIST_TOP + BOX.height + SLOT_TOP) / 2 + 18}>
                指すのは末尾だけ
              </text>
            )}
            <text x={left} y={SLOT_TOP + BOX.height + 26}>
              {at === 0 ? "いつも 1 個" : `途中のスロットなら ${FEWEST_OWNED}〜${MOST_OWNED} 個`}
            </text>
            {at > 0 && (
              <a href={href("operate", { example: splitExample.title })}>
                <text className="is-right" x={right} y={SLOT_TOP + BOX.height + 26}>
                  {MOST_OWNED + 1} 個になると分割
                </text>
              </a>
            )}
          </g>
        );
      })}
    </>
  );
}

/** The parts of a page, with its list of records and its slots drawn out of the parts that hold them. */
export function NodeLevel({ node }: { node: TreeNode }) {
  const id = useId();
  const route = useRoute();
  const page = nodePageOf(node);
  const arrow = `url(#${id})`;
  const hrefOf = (step: Step): string => nodeHref(route, node.id, [step]);
  return (
    <svg className="overview-figure is-node" width={WIDTH} height={HEIGHT} aria-label="ノードの中">
      <defs>
        <marker
          id={id}
          viewBox="0 0 8 8"
          refX="7"
          refY="4"
          markerWidth="7"
          markerHeight="7"
          orient="auto-start-reverse"
        >
          <path d="M 0 0 L 8 4 L 0 8 z" />
        </marker>
      </defs>
      <Drawn count={chainOf(page).length} />
      <Strip hrefOf={hrefOf} arrow={arrow} />
      <Owned page={page} />
      <Pointed page={page} hrefOf={hrefOf} arrow={arrow} />
      <List page={page} hrefOf={hrefOf} arrow={arrow} />
      <Slots page={page} arrow={arrow} />
    </svg>
  );
}
