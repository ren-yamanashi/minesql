import { NOT_IN_ORDER, offsetText } from "./band";
import { scaledSpans, type Span } from "./geometry";
import type { Level, LevelCell } from "./levels";

/** Narrower than this, the names of the fields of the page header would not fit. */
const MIN_CELL = 90;
const ZOOM_HEIGHT = 34;

const arrows = { forward: "後ろへ伸びる →", backward: "← 前へ伸びる" } as const;

const drawn = ({ cells }: Level): LevelCell[] => cells.filter(({ kind }) => kind !== "empty");

/** From the open cell to the whole band below it, as a magnifier does. */
function Zoom({ span, width }: { span: Span; width: number }) {
  const points = [
    [span.left, 0],
    [span.left + span.width, 0],
    [width, ZOOM_HEIGHT],
    [0, ZOOM_HEIGHT],
  ];
  return (
    <svg className="layouts-zoom" width={width} height={ZOOM_HEIGHT} aria-hidden="true">
      <polygon points={points.map((point) => point.join(",")).join(" ")} />
    </svg>
  );
}

type Props = {
  level: Level;
  width: number;
  /** The field that the pointer is on, here or in the table. Only the lowest band has a table. */
  pointed?: string;
  onPoint?: (name: string | undefined) => void;
};

export function BandLevel({ level, width, pointed, onPoint }: Props) {
  const cells = drawn(level);
  const spans = scaledSpans(cells, width, MIN_CELL);
  const open = cells.findIndex(({ inside }) => inside === "open");
  const before = level.origin === undefined ? undefined : cells.indexOf(level.cells[level.origin]);
  return (
    <section>
      <header className="layouts-head">
        <h2>{level.title}</h2>
        {level.choices.length > 0 && (
          <nav aria-label="種類">
            {level.choices.map(({ name, href, isCurrent }) => (
              <a key={name} href={href} aria-current={isCurrent ? "true" : undefined}>
                {name}
              </a>
            ))}
          </nav>
        )}
        {level.notes.length > 0 && <span>{level.notes.join("、")}</span>}
        {!level.inAddressOrder && <span>{NOT_IN_ORDER}</span>}
      </header>
      <div className="layouts-cells">
        {cells.map((cell, at) => (
          <div
            key={`${at} ${cell.name}`}
            className={[
              "layouts-cell",
              cell.bits === undefined ? "is-variable" : "",
              cell.inside === undefined ? "" : "has-inside",
              cell.inside === "open" ? "is-open" : "",
              cell.name === pointed || cell.isSelected ? "is-pointed" : "",
            ].join(" ")}
            style={{ width: spans[at].width }}
            onPointerEnter={() => onPoint?.(cell.name)}
            onPointerLeave={() => onPoint?.(undefined)}
          >
            <span className={`layouts-offset${at === before ? " is-origin" : ""}`}>
              {at === before
                ? "起点"
                : cell.start !== undefined && (level.unit === "bit" ? cell.start : offsetText(cell.start))}
            </span>
            <a href={cell.href} aria-expanded={cell.inside === undefined ? undefined : cell.inside === "open"}>
              <strong>{cell.name}</strong>
              <span>{cell.size}</span>
              {cell.grows && <span>{arrows[cell.grows]}</span>}
            </a>
          </div>
        ))}
      </div>
      {open >= 0 && <Zoom span={spans[open]} width={width} />}
    </section>
  );
}
