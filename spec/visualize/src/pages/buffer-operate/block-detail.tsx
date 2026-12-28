import type { ReactNode } from "react";
import { type Block, isDirty } from "./pool";
import "./block-detail.css";

const IO = { none: "なし", read: "読み込み中", write: "書き出し中" };

/** The state of the block, as the specification names the three. */
export function stateOf(block: Block, isReady: boolean): string {
  if (block.page !== undefined) return "ページが入っている";
  return isReady ? "使う準備ができた" : "空";
}

/** The values of the block by the names of its attributes. */
export function attributesOf(block: Block, isReady: boolean): [name: string, value: string][] {
  return [
    ["状態", stateOf(block, isReady)],
    ["入っているページの ID", block.page === undefined ? "–" : `ページ ${block.page}`],
    ["Pin", String(block.pins)],
    ["ラッチ", block.latch ?? "なし"],
    ["I/O の状態", IO[block.io]],
    ["最初にアクセスした時刻", block.accessedAt === undefined ? "–" : `${block.accessedAt} 秒`],
    ["最新の変更の LSN", block.newestLsn === undefined ? "–" : String(block.newestLsn)],
    ["最初の変更の LSN", isDirty(block) ? String(block.oldestLsn) : "– (クリーン)"],
  ];
}

type Props = {
  block: Block;
  isReady: boolean;
  /** What follows the name of the block ("ブロック") or of an attribute, on a page that says more about them. */
  hint?: (name: string) => ReactNode;
};

/** What one block holds besides its page. */
export function BlockDetail({ block, isReady, hint = () => null }: Props) {
  return (
    <section className="block-detail">
      <h3>
        ブロック {block.id} の中{hint("ブロック")}
      </h3>
      <dl>
        {attributesOf(block, isReady).map(([attribute, value]) => (
          <div key={attribute}>
            <dt>
              {attribute}
              {hint(attribute)}
            </dt>
            <dd>{value}</dd>
          </div>
        ))}
      </dl>
    </section>
  );
}
