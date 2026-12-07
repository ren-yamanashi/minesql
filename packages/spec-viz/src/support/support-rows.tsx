import { useId, useState } from "react";
import texts from "virtual:ui-texts";
import type { SupportItem, SupportMark, SupportRow, SupportSource } from "../../extract/support-tables.ts";
import { markKind } from "../../site/support.ts";
import { InlineText } from "../relation/spec-markdown.tsx";
import { Button } from "../ui/button.tsx";
import { Decor, HiddenText } from "../ui/decor.tsx";

/**
 * The rows of a level of a table of support, each its mark and its name. Selecting a row opens, below it, its
 * description, its source and the rows of the level below it, and selecting it again closes them; every row starts
 * closed. Only the table of the first level has a head.
 */
export function SupportRows({ rows, nested = false }: { rows: SupportRow[]; nested?: boolean }) {
  return (
    <table className={nested ? "support-table support-table-nested" : "support-table"}>
      {!nested && (
        <thead>
          <tr>
            <th scope="col" className="support-mark-head">
              {texts.support.mark}
            </th>
            <th scope="col">{texts.support.feature}</th>
          </tr>
        </thead>
      )}
      <tbody>
        {rows.map((row, index) => (
          <Row key={index} row={row} />
        ))}
      </tbody>
    </table>
  );
}

function Row({ row }: { row: SupportRow }) {
  const [open, setOpen] = useState(false);
  const detail = useId();
  return (
    <>
      <tr className={open ? "support-row support-row-open" : "support-row"}>
        <td className="support-mark-cell">
          <Mark mark={row.mark} />
        </td>
        <th scope="row" className="support-name">
          <Button
            kind="plain"
            className="support-toggle"
            onClick={() => setOpen((shown) => !shown)}
            shows={{ id: detail, shown: open }}
          >
            <Decor className="support-caret">{open ? "▾" : "▸"}</Decor>
            <InlineText text={row.name} />
          </Button>
        </th>
      </tr>
      <tr id={detail} className="support-detail" hidden={!open}>
        {open && (
          <td colSpan={2}>
            <p className="support-description">
              <InlineText text={row.description} />
            </p>
            <Source source={row.source} />
            {row.rows.length > 0 && <SupportRows rows={row.rows} nested />}
          </td>
        )}
      </tr>
    </>
  );
}

/** A mark by its sign (○, × or 一部) and its tint; screen readers read its words in place of the sign. */
export function Mark({ mark }: { mark: SupportMark }) {
  const kind = markKind(mark);
  return (
    <span className={`support-mark support-mark-${kind}`}>
      <Decor>{mark}</Decor>
      <HiddenText>{texts.support[kind]}</HiddenText>
    </span>
  );
}

/** The features no mark tells, each its name, what it is, and its source. */
export function SupportOthers({ items }: { items: SupportItem[] }) {
  return (
    <ul className="support-others">
      {items.map((item, index) => (
        <li key={index}>
          <span className="support-other-name">
            <InlineText text={item.name} />
          </span>
          {": "}
          <InlineText text={item.description} />
          <Source source={item.source} />
        </li>
      ))}
    </ul>
  );
}

function Source({ source }: { source: SupportSource }) {
  return (
    <p className="support-source">
      {texts.support.source} <code>{`${source.file}:${source.line}`}</code>
    </p>
  );
}
