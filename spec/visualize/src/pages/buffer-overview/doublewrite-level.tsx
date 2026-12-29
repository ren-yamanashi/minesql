import { PANEL } from "../overview/map/nest";
import { Arrowhead, ARROW } from "./arrowhead";
import { DIRECTORY_NAME, SLOTS } from "./doublewrite-files";
import { arrows, DIRECTORY, NAME_ROOM, PAD, type PlacedFile, placedFiles, threads } from "./doublewrite-figure";
import { HintedName } from "./hinted-name";
import { DOUBLEWRITE_TITLE } from "./levels";
import { partTexts } from "./parts";
import "./doublewrite-level.css";

function FileView({ name, box, strip, regions, size }: PlacedFile) {
  const middle = strip.x + strip.width / 2;
  const bottom = strip.y + strip.height;
  const right = strip.x + strip.width;
  return (
    <g>
      <rect className="buffer-doublewrite-file" {...box} rx="6" />
      <HintedName name={name} x={box.x + PAD} y={box.y + 32} />
      {regions.map(({ name: part, from, pages, box: at }) => (
        <g key={from} className={`buffer-doublewrite-region${part === SLOTS ? " is-single" : ""}`}>
          <rect {...at} />
          <HintedName name={part} x={at.x + at.width / 2} y={at.y + at.height / 2} isCentered />
          <text x={at.x + at.width / 2} y={at.y + at.height / 2 + 24}>
            {pages} ページ
          </text>
        </g>
      ))}
      <path
        className="buffer-doublewrite-span"
        d={`M${strip.x} ${bottom + 10} v12 M${strip.x} ${bottom + 16} H${right} M${right} ${bottom + 10} v12`}
      />
      <text className="buffer-doublewrite-size" x={middle} y={bottom + 44}>
        {size.formula}
        <tspan x={middle} dy="22">
          {size.given}: {size.expression} = <tspan className="is-total">{size.total}</tspan>
        </tspan>
      </text>
    </g>
  );
}

/** Inside the doublewrite files: the parts of each file as wide as their pages, and which write of which thread goes to which file. */
export function DoublewriteLevel() {
  return (
    <>
      <p className="buffer-level-lead">{partTexts[DOUBLEWRITE_TITLE]}</p>
      <svg
        className="buffer-doublewrite"
        viewBox={`0 0 ${PANEL.width} ${PANEL.height}`}
        aria-label="二重書き込みファイルの構成"
      >
        <Arrowhead />
        {threads.map(({ name, box }) => (
          <g key={name} className="buffer-doublewrite-thread">
            <rect {...box} rx="8" />
            <HintedName name={name} x={box.x + box.width / 2} y={box.y + box.height / 2 + 6} isCentered />
          </g>
        ))}
        <rect className="buffer-whole-disk" {...DIRECTORY} rx="6" />
        <HintedName
          name={DIRECTORY_NAME}
          x={DIRECTORY.x + PAD}
          y={DIRECTORY.y + DIRECTORY.height - NAME_ROOM / 2 + 6}
        />
        {placedFiles.map((file) => (
          <FileView key={file.name} {...file} />
        ))}
        {arrows.map(({ path, text, x, y }) => (
          <g key={path} className="buffer-flow">
            <path d={path} markerEnd={ARROW} />
            <text x={x} y={y}>
              {text}
            </text>
          </g>
        ))}
      </svg>
    </>
  );
}
