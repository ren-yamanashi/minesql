import { type CSSProperties, Fragment, use, useEffect, useRef } from "react";
import texts from "virtual:ui-texts";
import { fill } from "../../site/ui-texts.ts";
import type { LayoutGroup, LayoutTable } from "../../site/layouts.ts";
import { Decor, HiddenText } from "../ui/decor.tsx";
import { hintTrigger } from "../ui/hint.ts";
import { Section } from "../ui/section.tsx";
import { fieldHtml } from "./field-html.ts";
import { openTable, showTable } from "./open-table.ts";
import { bandPieces, bytesPerRow, type Piece } from "./pieces.ts";
import { OpenOnPageContext, PageBandsContext, takeRequestedTable } from "./table-pages.ts";

/**
 * The byte tables of the page, each as a band of its fields, grouped by the storage engine's parts. Opens the table a
 * field of another page asked for (see requestTable) when the page is shown.
 */
export function ByteLayouts({ groups }: { groups: LayoutGroup[] }) {
  const bands = useRef(new Map<string, HTMLElement>());
  const open = (from: HTMLElement, tableId: string) => {
    const band = bands.current.get(tableId);
    if (band) openTable(from, band);
  };
  useEffect(() => {
    const requested = takeRequestedTable((tableId) => bands.current.has(tableId));
    const band = requested === undefined ? undefined : bands.current.get(requested);
    if (band) showTable(band);
  }, [groups]);
  return (
    <Section className="layouts" heading={texts.layouts.heading} hint={texts.layouts.hint}>
      {groups.map((group) => {
        const tables = group.tables.map((table) => (
          <Band
            key={table.id}
            table={table}
            onOpen={open}
            bandRef={(element) => {
              if (element) bands.current.set(table.id, element);
              else bands.current.delete(table.id);
            }}
          />
        ));
        return group.part ? (
          <Section className="layout-group" key={group.part} heading={group.part} headingClassName="layout-part">
            {tables}
          </Section>
        ) : (
          <div className="layout-group" key="">
            {tables}
          </div>
        );
      })}
    </Section>
  );
}

/**
 * A byte table drawn as a band among the page's diagrams. Shows itself when a field or a message of another page asked
 * for it (see requestTable) as the page is shown; its fields open the bands drawn among the same diagrams.
 */
export function DiagramBand({ table }: { table: LayoutTable }) {
  const band = useRef<HTMLElement | null>(null);
  const bands = use(PageBandsContext);
  useEffect(() => {
    if (band.current && takeRequestedTable((tableId) => tableId === table.id)) showTable(band.current);
  }, [table.id]);
  const open = (from: HTMLElement, tableId: string) => {
    const opened = bands?.get(tableId);
    if (opened) openTable(from, opened);
  };
  return (
    <Band
      table={table}
      onOpen={open}
      bandRef={(element) => {
        band.current = element;
        if (element) bands?.set(table.id, element);
        else bands?.delete(table.id);
      }}
    />
  );
}

interface BandProps {
  table: LayoutTable;
  /** The bytes of a row: bytesPerRow, so that a byte is as wide in each band of the page, unless the page says. */
  perRow?: number;
  /** A name breaks only after its underscores (`message_` / `type`), never inside a word. */
  wordBreaks?: boolean;
  onOpen: (from: HTMLElement, tableId: string) => void;
  bandRef: (element: HTMLElement | null) => void;
}

/** A byte table as a band of its fields. */
export function Band({ table, perRow = bytesPerRow, wordBreaks = false, onOpen, bandRef }: BandProps) {
  return (
    <figure className={wordBreaks ? "band band-word-breaks" : "band"} ref={bandRef}>
      <figcaption className="band-title">{table.title}</figcaption>
      <div className="band-rows" style={{ "--columns": perRow } as CSSProperties}>
        {bandPieces(table.fields, perRow).map((piece) => (
          // A field's name may be in the table twice (`\0`): its place in the table tells the two apart.
          <Field
            key={`${table.fields.indexOf(piece.field)} ${piece.row}`}
            tableId={table.id}
            index={table.fields.indexOf(piece.field)}
            piece={piece}
            shaded={table.fields.indexOf(piece.field) % 2 === 1}
            wordBreaks={wordBreaks}
            onOpen={onOpen}
          />
        ))}
      </div>
    </figure>
  );
}

interface FieldProps {
  tableId: string;
  /** The field's place in its table. */
  index: number;
  piece: Piece;
  /** Every other field is shaded darker, so that the pieces of a field read as one. */
  shaded: boolean;
  wordBreaks: boolean;
  onOpen: (from: HTMLElement, tableId: string) => void;
}

function Field({ tableId, index, piece, shaded, wordBreaks, onOpen }: FieldProps) {
  const { field } = piece;
  const id = `${tableId} ${index} ${piece.row}`;
  const opens = field.opens;
  const openOnPage = use(OpenOnPageContext);
  const hint = hintTrigger({ id, title: field.name, html: fieldHtml(field, texts.layouts) }, !opens);
  const style = { gridRow: piece.row + 1, gridColumn: `${piece.column + 1} / span ${piece.columns}` };
  const className = [
    "field",
    ...(field.bytes === undefined ? ["field-text"] : []),
    ...(shaded ? ["field-shaded"] : []),
    ...(piece.shrunk ? ["field-shrunk"] : []),
    ...(piece.continues ? ["field-continues"] : []),
    ...(piece.continued ? ["field-continued"] : []),
    ...(field.opens ? ["field-opens"] : []),
  ].join(" ");
  const body = (
    <>
      {piece.continued ? (
        <span className="field-offset">{texts.layouts.continued}</span>
      ) : (
        field.offset !== undefined && <span className="field-offset">{field.offset}</span>
      )}
      <span className="field-name">
        {wordBreaks
          ? field.name.split(/(?<=_)/).map((word, index) => (
              <Fragment key={index}>
                {index > 0 && <wbr />}
                {word}
              </Fragment>
            ))
          : field.name}
        {field.opens && <Decor> ▸</Decor>}
      </span>
      <span className="field-size">{piece.shrunk ? fill(texts.layouts.shrunk, { size: field.size }) : field.size}</span>
      {!piece.continued && field.meaning && <HiddenText>{field.meaning.replaceAll("`", "")}</HiddenText>}
    </>
  );
  if (!opens) {
    return (
      <div className={className} style={style} {...hint.props}>
        {body}
      </div>
    );
  }
  return (
    <button
      type="button"
      className={className}
      style={style}
      {...hint.props}
      onClick={(event) => {
        hint.hide();
        if (field.opensPage !== undefined && openOnPage) openOnPage(field.opensPage, opens);
        else onOpen(event.currentTarget, opens);
      }}
    >
      {body}
    </button>
  );
}
