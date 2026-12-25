import { offsetText, type Band } from "./band";
import { CellView } from "./cell-view";
import { foldRows, rowBits, type Piece, type Row } from "./geometry";

const BYTE = 8;
/** Room for "1 ビット", the widest text of a field that is this short. */
const MIN_WHOLE = 60;

type Props = { layout: string; band: Band; width: number; min: number; selected?: string };

/** One mark per byte, for fields that start in the middle of one. */
function ByteRuler({ row, perRow }: { row: Row; perRow: number }) {
  const start = row.start ?? 0;
  const bits = row.pieces.reduce((sum, piece) => sum + piece.bits, 0);
  return (
    <div className="layouts-ruler">
      {Array.from({ length: Math.ceil(bits / BYTE) }, (_, index) => (
        <span key={index} style={{ width: `${(BYTE / perRow) * 100}%` }}>
          {offsetText(start + index * BYTE)}
        </span>
      ))}
    </div>
  );
}

function StartAxis({ row, perRow }: { row: Row; perRow: number }) {
  return (
    <div className="layouts-axis">
      {row.pieces.map((piece) => (
        <span key={piece.cell.name} style={{ left: `${(piece.left / perRow) * 100}%` }}>
          {piece.first && piece.cell.start !== undefined && offsetText(piece.cell.start)}
        </span>
      ))}
    </div>
  );
}

/** The fields at their true lengths, folded at a fixed number of bytes when they do not fit on one row. */
export function BandFold({ layout, band, width, min, selected }: Props) {
  const perRow = rowBits(band.cells, width, min, MIN_WHOLE);
  const rows = foldRows(band.cells, perRow);
  const inBytes = band.cells.some((cell) => (cell.start ?? 0) % BYTE !== 0);
  const pieces = rows.flatMap((row) => row.pieces);
  const carriesText = (piece: Piece): boolean => {
    const own = pieces.filter((other) => other.cell === piece.cell);
    const widest = Math.max(...own.map((other) => other.bits));
    return own.find((other) => other.bits === widest) === piece;
  };
  return (
    <div style={{ width }}>
      {rows.map((row, index) => (
        <div key={index}>
          {inBytes && row.start !== undefined ? (
            <ByteRuler row={row} perRow={perRow} />
          ) : (
            row.start !== undefined && <StartAxis row={row} perRow={perRow} />
          )}
          <div className="layouts-cells is-fold">
            {row.pieces.map((piece) => (
              <CellView
                key={piece.cell.name}
                layout={layout}
                cell={piece.cell}
                style={{ width: `${(piece.bits / perRow) * 100}%` }}
                selected={piece.cell.name === selected}
                continued={!carriesText(piece)}
                open={{ left: !piece.first, right: !piece.last }}
              />
            ))}
          </div>
        </div>
      ))}
    </div>
  );
}
