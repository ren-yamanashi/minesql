import { firstServer, type Server } from "./disk";
import { after, type Operation } from "./simulate/run";

export type Example = { title: string; server: Server; operation: Operation };

const from = (title: string, before: readonly Operation[], operation: Operation): Example => ({
  title,
  server: after(firstServer(), before),
  operation,
});

const undo = (gap: "quick" | "slow"): Operation => ({ kind: "extend-undo", gap });

export const examples: Example[] = [
  from("テーブルを作る", [], { kind: "create", table: "b", indexes: 1 }),
  from("インデックスが 2 つのテーブルを作る", [], { kind: "create", table: "b", indexes: 2 }),
  from("同じパスにファイルがあるテーブルを作る", [{ kind: "place", from: "a", to: "b" }], {
    kind: "create",
    table: "b",
    indexes: 1,
  }),
  from("テーブルを消す", [], { kind: "drop", table: "a" }),
  from("消したテーブルを、同じ名前で作る", [{ kind: "drop", table: "a" }], { kind: "create", table: "a", indexes: 1 }),
  from("サーバーを起動する", [{ kind: "stop" }], { kind: "start" }),
  from(
    "同じテーブルスペース ID のファイルが 2 つあるサーバーを起動する",
    [{ kind: "stop" }, { kind: "place", from: "a", to: "b" }],
    { kind: "start" },
  ),
  from("システムテーブルスペースを伸ばす", [], { kind: "extend-system" }),
  from("undo テーブルスペースを、50 ミリ秒ごとに 3 回伸ばす (3 回目)", [undo("slow"), undo("quick")], undo("quick")),
  from(
    "続けて伸ばした undo テーブルスペースを、1 秒後に伸ばす",
    [undo("slow"), undo("quick"), undo("quick")],
    undo("slow"),
  ),
];
