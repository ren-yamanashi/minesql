import { memo } from "react";
import { useRoute } from "../../route/route";
import { Part } from "../overview/part";
import { Arrowhead, ARROW } from "./arrowhead";
import { HintedName } from "./hinted-name";
import { DOUBLEWRITE, DOUBLEWRITE_BOX, DOUBLEWRITE_TITLE, placeHref, POOL, POOL_BOX, size } from "./levels";

const USER = { x: 400, y: 30, width: 200, height: 56 };
const READER = { x: 700, y: 30, width: 200, height: 56 };
const DISK = { x: 60, y: 420, width: 880, height: 120 };
const FILE = { y: DOUBLEWRITE_BOX.y, width: DOUBLEWRITE_BOX.width, height: DOUBLEWRITE_BOX.height };

/** The files on disk, with the place that the box of a file opens. */
const FILES: { name: string; x: number; place?: string[] }[] = [
  { name: "redo ログ", x: 90 },
  { name: DOUBLEWRITE_TITLE, x: DOUBLEWRITE_BOX.x, place: [DOUBLEWRITE] },
  { name: "データファイル", x: 670 },
];

/** What the pool does to each file, with the order of the writes of one page, and where the text stands to stay clear of the other lines. */
const FLOWS = [
  { file: 0, text: "① 変更の記録を書く", anchor: "end", near: 0.3, shift: -24, aside: 0, isRead: false },
  { file: 1, text: "② ページのコピーを書く", anchor: "end", near: 0.48, shift: -10, aside: 0, isRead: false },
  { file: 2, text: "③ ページを書く", anchor: "end", near: 0.3, shift: -12, aside: 0, isRead: false },
  { file: 2, text: "ページを読み込む", anchor: "start", near: 0.3, shift: 14, aside: 36, isRead: true },
] as const;

const middle = POOL_BOX.x + POOL_BOX.width / 2;
const bottom = POOL_BOX.y + POOL_BOX.height;
const asked = { from: USER.y + USER.height, to: POOL_BOX.y, text: (USER.y + USER.height + POOL_BOX.y) / 2 + 4 };

/** The whole picture: what asks the pool for pages, the pool in memory, and the files on disk. */
export const WholeLevel = memo(function WholeLevel() {
  const route = useRoute();
  return (
    <svg className="buffer-whole" viewBox={`0 0 ${size.width} ${size.height}`} aria-label="バッファプールと、その周り">
      <Arrowhead />

      <rect className="buffer-whole-box" {...USER} rx="6" />
      <HintedName name="B+Tree" x={USER.x + USER.width / 2} y={USER.y + USER.height / 2 + 6} isCentered />
      <path className="buffer-whole-line" d={`M${middle - 12} ${asked.from} V${asked.to - 3}`} markerEnd={ARROW} />
      <text className="is-end" x={middle - 24} y={asked.text}>
        ページ ID でページを要求する
      </text>
      <path className="buffer-whole-line" d={`M${middle + 12} ${asked.to} V${asked.from + 3}`} markerEnd={ARROW} />
      <text x={middle + 24} y={asked.text}>
        ページを返す
      </text>

      <rect className="buffer-whole-box" {...READER} rx="6" />
      <HintedName
        name="オプティマイザ"
        x={READER.x + READER.width / 2}
        y={READER.y + READER.height / 2 + 6}
        isCentered
      />
      <path
        className="buffer-whole-line"
        d={`M${READER.x + READER.width / 2} ${READER.y + READER.height} L${POOL_BOX.x + POOL_BOX.width - 20} ${POOL_BOX.y - 3}`}
        markerEnd={ARROW}
      />
      <text x={READER.x + 32} y={READER.y + READER.height + 48}>
        インデックスのページ数を読む
      </text>

      <text className="buffer-whole-place" x={POOL_BOX.x - 14} y={POOL_BOX.y + 18}>
        メモリ
      </text>
      <Part {...POOL_BOX} href={placeHref(route, [POOL])}>
        <text className="buffer-whole-pool" x={POOL_BOX.width / 2} y={POOL_BOX.height / 2 + 7}>
          バッファプール
        </text>
      </Part>

      <rect className="buffer-whole-disk" {...DISK} rx="6" />
      <text className="buffer-whole-place is-start" x={DISK.x + 12} y={DISK.y + 22}>
        ディスク
      </text>
      {FLOWS.map(({ file, text, anchor, near, shift, aside, isRead }) => {
        const to = FILES[file].x + FILE.width / 2 + aside;
        const from = middle + (to - aside - middle) / 4 + aside;
        const line = isRead ? `M${to} ${FILE.y} L${from} ${bottom + 3}` : `M${from} ${bottom} L${to} ${FILE.y - 3}`;
        return (
          <g key={text}>
            <path className="buffer-whole-line" d={line} markerEnd={ARROW} />
            <text
              className={`is-${anchor}`}
              x={from + (to - from) * near + shift}
              y={bottom + (FILE.y - bottom) * near + 4}
            >
              {text}
            </text>
          </g>
        );
      })}
      {FILES.map(({ name, x, place }) => (
        <g key={name}>
          {place === undefined ? (
            <rect className="buffer-whole-box" x={x} {...FILE} rx="6" />
          ) : (
            <a href={placeHref(route, place)} aria-label={`${name}の中`}>
              <rect className="buffer-whole-box is-open" x={x} {...FILE} rx="6" />
            </a>
          )}
          <HintedName name={name} x={x + FILE.width / 2} y={FILE.y + FILE.height / 2 + 6} isCentered />
        </g>
      ))}
      <text className="buffer-whole-order" x={DISK.x + DISK.width / 2} y={DISK.y + DISK.height - 6}>
        ① ② ③ は、ページを 1 枚書き出すときの順
      </text>
    </svg>
  );
});
