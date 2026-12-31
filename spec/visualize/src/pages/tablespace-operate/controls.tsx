import { useState } from "react";
import { type Example, examples } from "./examples";
import { DISK_EXTENTS, EXTENT } from "./scale";
import type { Direction } from "./simulate/allocate";
import type { ReserveKind } from "./simulate/reserve";
import { canRun, freeablePages, type Operation } from "./simulate/run";
import { type SegmentName, segmentText, type Space, startSpace } from "./space";

type Props = {
  space: Space;
  onRun: (operation: Operation) => void;
  onReset: (space: Space) => void;
  onExample: (example: Example) => void;
};
type RowProps = Pick<Props, "space" | "onRun">;

const DIRECTIONS: readonly [Direction, string][] = [
  ["up", "上へ"],
  ["down", "下へ"],
  ["none", "指定なし"],
];

function Choice<T extends string | number>({
  label,
  value,
  options,
  onChoose,
}: {
  label: string;
  value: T;
  options: readonly (readonly [T, string])[];
  onChoose: (value: T) => void;
}) {
  return (
    <label>
      {label}
      <select
        value={value}
        onChange={({ target }) => {
          const chosen = options.find(([option]) => String(option) === target.value);
          if (chosen !== undefined) onChoose(chosen[0]);
        }}
      >
        {options.map(([option, text]) => (
          <option key={option} value={option}>
            {text}
          </option>
        ))}
      </select>
    </label>
  );
}

function Run({ space, onRun, operation, children }: RowProps & { operation: Operation; children: string }) {
  return (
    <button type="button" disabled={!canRun(space, operation)} onClick={() => onRun(operation)}>
      {children}
    </button>
  );
}

function AllocateRow({ space, onRun }: RowProps) {
  const [segment, setSegment] = useState<SegmentName>("leaf");
  const [direction, setDirection] = useState<Direction>("up");
  const [hint, setHint] = useState(0);
  return (
    <div className="operate-row">
      <Choice
        label="要求する segment"
        value={segment}
        options={[
          ["leaf", segmentText.leaf],
          ["branch", segmentText.branch],
        ]}
        onChoose={setSegment}
      />
      <label>
        ヒント (望むページの番号)
        <input
          type="number"
          min={0}
          max={DISK_EXTENTS * EXTENT - 1}
          value={hint}
          onChange={({ target }) =>
            setHint(Math.min(Math.max(Math.trunc(target.valueAsNumber) || 0, 0), DISK_EXTENTS * EXTENT - 1))
          }
        />
      </label>
      <Choice label="方向" value={direction} options={DIRECTIONS} onChoose={setDirection} />
      <Run space={space} onRun={onRun} operation={{ kind: "allocate", segment, hint, direction }}>
        ページを要求する
      </Run>
    </div>
  );
}

function FreeRow({ space, onRun }: RowProps) {
  const [chosen, setChosen] = useState<number>();
  const pages = freeablePages(space);
  const page = chosen !== undefined && pages.includes(chosen) ? chosen : (pages.at(-1) ?? -1);
  return (
    <div className="operate-row">
      <Choice
        label="解放するページ"
        value={page}
        options={pages.length === 0 ? [[-1, "無し"]] : pages.map((one) => [one, String(one)] as const)}
        onChoose={setChosen}
      />
      <Run space={space} onRun={onRun} operation={{ kind: "free", page }}>
        ページを解放する
      </Run>
      <Run space={space} onRun={onRun} operation={{ kind: "drop" }}>
        B+Tree を消す
      </Run>
      <Run space={space} onRun={onRun} operation={{ kind: "drop", stop: "leaf" }}>
        B+Tree を消す操作を途中で止める
      </Run>
    </div>
  );
}

function ReserveRow({ space, onRun }: RowProps) {
  const [as, setKind] = useState<ReserveKind>("normal");
  const [extents, setExtents] = useState(2);
  return (
    <div className="operate-row">
      <Choice
        label="操作の種類"
        value={as}
        options={[
          ["normal", "通常 (B+Tree への挿入)"],
          ["cleanup", "片付け (レコードの削除)"],
        ]}
        onChoose={setKind}
      />
      <Choice
        label="要る extent の数"
        value={extents}
        options={[1, 2, 3, 4].map((count) => [count, String(count)] as const)}
        onChoose={setExtents}
      />
      <Run space={space} onRun={onRun} operation={{ kind: "reserve", as, extents }}>
        extent を予約する
      </Run>
      <Run space={space} onRun={onRun} operation={{ kind: "release" }}>
        予約した操作を終える
      </Run>
      <Run space={space} onRun={onRun} operation={{ kind: "disk", isFull: !space.isDiskFull }}>
        {space.isDiskFull ? "ファイルを伸ばせるようにする" : "ファイルを伸ばせなくする"}
      </Run>
    </div>
  );
}

export function Controls({ space, onRun, onReset, onExample }: Props) {
  return (
    <div className="operate-controls">
      <AllocateRow space={space} onRun={onRun} />
      <FreeRow space={space} onRun={onRun} />
      <ReserveRow space={space} onRun={onRun} />
      <div className="operate-row is-quiet">
        例で見る:
        {examples.map((example) => (
          <button key={example.title} type="button" onClick={() => onExample(example)}>
            {example.title}
          </button>
        ))}
        <button type="button" onClick={() => onReset(startSpace())}>
          最初の状態に戻す
        </button>
      </div>
    </div>
  );
}
