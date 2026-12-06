import { type CSSProperties, useRef } from "react";
import type { LayoutGroup, LayoutTable } from "../../site/layouts.ts";
import { hideHovered, showHovered } from "../diagram/hover.ts";
import { fieldHtml } from "./field-html.ts";
import { openTable } from "./open-table.ts";
import { bandPieces, bytesPerRow, type Piece } from "./pieces.ts";

/** The byte tables of the page, each as a band of its fields, grouped by the storage engine's parts. */
export function ByteLayouts({ groups }: { groups: LayoutGroup[] }) {
  const bands = useRef(new Map<string, HTMLElement>());
  const open = (from: HTMLElement, tableId: string) => {
    const band = bands.current.get(tableId);
    if (band) openTable(from, band);
  };
  return (
    <section className="layouts" aria-labelledby="layouts-heading">
      <div className="layouts-head">
        <h2 id="layouts-heading" className="layouts-heading">
          データの並び
        </h2>
        <p className="layouts-hint">欄にマウスを載せると意味が出ます。▸ の欄をクリックすると、その欄の並びに移ります</p>
      </div>
      {groups.map((group) => (
        <div className="layout-group" key={group.part ?? ""}>
          {group.part && <h3 className="layout-part">{group.part}</h3>}
          {group.tables.map((table) => (
            <Band
              key={table.id}
              table={table}
              onOpen={open}
              bandRef={(element) => {
                if (element) bands.current.set(table.id, element);
                else bands.current.delete(table.id);
              }}
            />
          ))}
        </div>
      ))}
    </section>
  );
}

interface BandProps {
  table: LayoutTable;
  onOpen: (from: HTMLElement, tableId: string) => void;
  bandRef: (element: HTMLElement | null) => void;
}

/** A byte table as a band of its fields. */
export function Band({ table, onOpen, bandRef }: BandProps) {
  return (
    <figure className="band" ref={bandRef}>
      <figcaption className="band-title">{table.title}</figcaption>
      <div className="band-rows" style={{ "--columns": bytesPerRow } as CSSProperties}>
        {bandPieces(table.fields).map((piece) => (
          <Field
            key={`${piece.field.name} ${piece.row}`}
            tableId={table.id}
            piece={piece}
            shaded={table.fields.indexOf(piece.field) % 2 === 1}
            onOpen={onOpen}
          />
        ))}
      </div>
    </figure>
  );
}

interface FieldProps {
  tableId: string;
  piece: Piece;
  /** Every other field is shaded darker, so that the pieces of a field read as one. */
  shaded: boolean;
  onOpen: (from: HTMLElement, tableId: string) => void;
}

function Field({ tableId, piece, shaded, onOpen }: FieldProps) {
  const { field } = piece;
  const id = `${tableId} ${field.name} ${piece.row}`;
  const show = (element: HTMLElement) =>
    showHovered({ id, title: field.name, html: fieldHtml(field), rect: element.getBoundingClientRect() });
  const hide = () => hideHovered(id);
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
        <span className="field-offset">続き</span>
      ) : (
        field.offset !== undefined && <span className="field-offset">{field.offset}</span>
      )}
      <span className="field-name">
        {field.name}
        {field.opens && <span aria-hidden> ▸</span>}
      </span>
      <span className="field-size">{piece.shrunk ? `${field.size} (縮めて表示)` : field.size}</span>
    </>
  );
  const handlers = {
    onMouseEnter: (event: { currentTarget: HTMLElement }) => show(event.currentTarget),
    onMouseLeave: hide,
    onFocus: (event: { currentTarget: HTMLElement }) => show(event.currentTarget),
    onBlur: hide,
  };
  const opens = field.opens;
  if (!opens) {
    return (
      <div className={className} style={style} {...handlers}>
        {body}
      </div>
    );
  }
  return (
    <button
      type="button"
      className={className}
      style={style}
      {...handlers}
      onClick={(event) => {
        hide();
        onOpen(event.currentTarget, opens);
      }}
    >
      {body}
    </button>
  );
}
