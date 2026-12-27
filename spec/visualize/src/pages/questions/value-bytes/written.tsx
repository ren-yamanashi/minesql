import "./written.css";

type Props = { value: string; bytes: string[]; length?: string[] };

/** The bytes of a value in a record, with its length in the array before the header. */
export function Written({ value, bytes, length }: Props) {
  return (
    <div className="written">
      <span>{value}</span>
      <div>
        {length !== undefined && (
          <>
            <Bytes name="長さの配列" bytes={length} isLength />
            <span>…</span>
          </>
        )}
        <Bytes name="値" bytes={bytes} />
      </div>
    </div>
  );
}

function Bytes({ name, bytes, isLength = false }: { name: string; bytes: string[]; isLength?: boolean }) {
  return (
    <div className={isLength ? "written-bytes is-length" : "written-bytes"}>
      <div>
        {bytes.map((byte, at) => (
          <code key={at}>{byte}</code>
        ))}
      </div>
      <small>{name}</small>
    </div>
  );
}
