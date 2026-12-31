import { DEFAULT_SETTINGS, type Kind, resultOf, type Server, type Settings, startServer } from "./server";
import { after, type Operation } from "./simulate/run";

export type Example = { title: string; server: Server; operations: readonly Operation[] };

const stages = (count: number): Operation[] => Array.from({ length: count }, () => ({ kind: "stage" }));

/** The server whose next step is the first of the bulk load. */
const sorted = (kind: Kind, settings?: Partial<Settings>, previous?: Server): Server =>
  after(startServer(kind, { ...DEFAULT_SETTINGS, ...settings }, previous && resultOf(previous)), stages(3));

const full = after(startServer(), stages(6));
const half = after(sorted("secondary", { fill: 50, size: 1500 }), stages(3));

export const examples: readonly Example[] = [
  {
    title: "2 つのスレッドで走査し、マージしてから入れる",
    server: startServer(),
    operations: stages(6),
  },
  {
    title: "割合 100 のセカンダリインデックス",
    server: sorted("secondary"),
    operations: stages(2),
  },
  {
    title: "割合 100 で、主キーの順が変わらない作り直し",
    server: startServer("same order"),
    operations: stages(4),
  },
  {
    title: "割合を 80 に下げる",
    server: sorted("secondary", { fill: 80 }, full),
    operations: stages(2),
  },
  {
    title: "割合を 50 に下げる",
    server: sorted("secondary", { fill: 50 }, full),
    operations: stages(2),
  },
  {
    title: "割合を 10 に下げる",
    server: sorted("secondary", { fill: 10, size: 1500 }, half),
    operations: stages(2),
  },
  {
    title: "主キーの順が変わる作り直し",
    server: startServer("new order", { ...DEFAULT_SETTINGS, threads: 1, memory: 24 }),
    operations: stages(6),
  },
];
