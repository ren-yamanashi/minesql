import type { Answer } from "../answer";
import { type NodeText, Nodes } from "../nodes/nodes";
import { Calls } from "./calls";
import "./resume.css";

type Props = { saved: string; count?: { saved: number; now: number }; nodes: NodeText[] };

/** What the scan wrote down before it let the latch go, over the leaf nodes it comes back to. */
function Resumed({ saved, count, nodes }: Props) {
  return (
    <div className="resume">
      <dl>
        <dt>保存したもの</dt>
        <dd>{saved}</dd>
        {count !== undefined && (
          <>
            <dt>ページの変更回数</dt>
            <dd>
              {count.saved} →{" "}
              <strong className={count.now === count.saved ? undefined : "is-changed"}>{count.now}</strong>
            </dd>
          </>
        )}
      </dl>
      <Nodes nodes={nodes} />
    </div>
  );
}

export const resume: Answer = {
  lead: <Calls />,
  ask: "走査を再開するとき、保存したブロックのページは変わっているか",
  cases: [
    {
      id: "same",
      when: "変わっていない",
      then: "保存した位置に戻る",
      figure: <Resumed saved="キー 30" count={{ saved: 3, now: 3 }} nodes={[{ cells: "10 20 +30 40" }]} />,
      effect: "ルートノードから探さずに済む",
      details: [{ rule: "page-modify-count" }],
    },
    {
      id: "changed",
      when: "変わった",
      then: "保存したキーで探し直す",
      figure: (
        <Resumed
          saved="キー 30"
          count={{ saved: 3, now: 4 }}
          nodes={[{ cells: "10 20 _ _" }, { cells: "+30 40 50 60" }]}
        />
      ),
      effect: "レコードが別のノードへ移っていても見つかる",
      details: [{ rule: "restore-search-mode" }, { rule: "save-key-and-page" }, { rule: "scan-backward-reads-moved" }],
      simulation: "逆順の走査 (小さい方へ) の途中で、左のリーフノードがマージされる",
    },
    {
      id: "reread",
      when: "ページが別のブロックに読み直された",
      then: "保存したキーで探し直す",
      figure: (
        <Resumed
          saved="キー 30、ブロック 5"
          count={{ saved: 3, now: 4 }}
          nodes={[
            { cells: "_ _ _ _", label: "保存したブロック 5" },
            { cells: "10 20 +30 40", label: "ページが今あるブロック 9" },
          ]}
        />
      ),
      effect: "比べるのは、保存したブロックの値",
      details: [
        { rule: "saved-block-count-after-reread" },
        { rule: "page-modify-count", part: "rows.ブロックをページテーブルから外す" },
      ],
    },
    {
      id: "empty",
      when: "保存したとき、ツリーが空だった",
      then: "ツリーの端から始める",
      figure: <Resumed saved="キー無し" nodes={[{ cells: "10 20 _ _", label: "左端か右端から" }]} />,
      effect: "探し直すキーが無い",
      details: [{ rule: "save-empty-tree" }, { rule: "restore-empty-tree" }],
    },
  ],
  common: [
    "save-before-release",
    "restore-next-mtr",
    "save-per-read-call",
    "restore-before-next-read-call",
    "no-save-on-unique-read",
    "save-on-lock-wait",
    "save-position",
    "restore-result",
    "scan-forward",
    "scan-backward-latch-left-first",
  ],
};
