import { bandOf } from "../layouts/band";
import { layoutModel } from "../layouts/layout-model";
import { Explained } from "./hint";
import { Part } from "./part";
import type { PartName } from "./parts";
import type { Step } from "./place";

const WIDTH = 1100;
const BOX_HEIGHT = 52;
const MARGIN = 12;

/** Wide enough for the name, since the lengths in bytes differ too much to draw them to scale. */
const widths: Record<string, number> = {
  ファイルヘッダー: 124,
  ページヘッダー: 112,
  下端レコード: 104,
  上端レコード: 104,
  レコードの領域: 230,
  空き領域: 164,
  ページディレクトリ: 148,
  トレーラー: 90,
};

const steps: Record<string, Step> = {
  ページヘッダー: { kind: "layout", name: "page-header" },
  下端レコード: { kind: "field", name: "下端レコード" },
  上端レコード: { kind: "field", name: "上端レコード" },
  ページディレクトリ: { kind: "directory", name: "" },
};

const names = bandOf(layoutModel.layouts.page).cells.map(({ name }) => name as PartName);

const leftOf = (at: number): number => names.slice(0, at).reduce((sum, name) => sum + widths[name], MARGIN);

/** The parts of one page, from its first byte to its last. */
export function PageStrip({ hrefOf }: { hrefOf: (step: Step) => string }) {
  return (
    <svg
      className="overview-figure is-node"
      viewBox={`0 0 ${WIDTH} ${BOX_HEIGHT + 2 * MARGIN}`}
      aria-label="ページの中の並び"
    >
      {names.map((name, at) => (
        <Explained key={name} part={name}>
          <Part
            x={leftOf(at)}
            y={MARGIN}
            width={widths[name]}
            height={BOX_HEIGHT}
            href={steps[name] && hrefOf(steps[name])}
            kind={name === "空き領域" ? "is-unused" : ""}
          >
            <text className="is-middle" x={widths[name] / 2} y="31">
              {name}
            </text>
          </Part>
        </Explained>
      ))}
    </svg>
  );
}
