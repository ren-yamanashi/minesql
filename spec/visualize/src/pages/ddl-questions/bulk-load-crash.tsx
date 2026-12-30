import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Kind } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

type Held = { name: string; text: string; kind: Kind };

type Props = { held: Held[]; startup: string[]; result: string; label: string };

/** What each place holds when the server crashes, then what the startup does and what is left. */
function Crash({ held, startup, result, label }: Props) {
  return (
    <Picture width={340} height={294} label={label}>
      <Label x={10} y={16} text="クラッシュした時点" anchor="start" isStrong />
      {held.map(({ name, text, kind }, at) => (
        <g key={name}>
          <Label x={10} y={45 + at * 38} text={name} anchor="start" />
          <Box x={104} y={26 + at * 38} width={226} height={30} lines={[text]} kind={kind} />
        </g>
      ))}
      <Flow d="M170 174 V205" text="起動する" x={178} y={194} anchor="start" />
      <Box x={10} y={208} width={320} height={44} lines={startup} kind="memory" />
      <Label x={170} y={280} text={result} isStrong />
    </Picture>
  );
}

const NOT_LOGGED: Held = { name: "redo ログ", text: "作ったページの中身は無い", kind: "off" };
const UNDONE: Held = { name: "DDL ログ", text: "B+Tree の解放の記録がある", kind: "disk" };
const WRITTEN: Held = { name: "データファイル", text: "作ったページがすべてある", kind: "disk" };
const FREED = ["DDL ログの記録を再生し、", "作ったインデックスの B+Tree を解放する"];
const GONE = "インデックスは残らず、t の行は残る";

export const bulkLoadCrash: Answer = {
  lead: (
    <p>
      図の DDL は、テーブル t に ADD INDEX
      をする。一括ロードは、作ったページをバッファプールのフラッシュリストにだけ入れ、ページの中身を redo
      ログに書かない。構築の終わりに、作ったページをまとめてデータファイルに書き出す。破線の箱は、そこに無いもの。コミットの後の図は、一括ロードの後に、作ったページを変えた場合
    </p>
  ),
  ask: "サーバーがクラッシュしたのは、いつか",
  cases: [
    {
      id: "before-flush",
      when: "作ったページを書き出す前",
      then: "作りかけのインデックスを消す",
      figure: (
        <Crash
          held={[
            { name: "バッファプール", text: "作ったページがある (失われる)", kind: "dirty" },
            { name: "データファイル", text: "作ったページがそろっていない", kind: "off" },
            NOT_LOGGED,
            UNDONE,
          ]}
          startup={FREED}
          result={GONE}
          label="書き出す前のページは失われるが、DDL も未完了なので、起動のときに B+Tree を解放する"
        />
      ),
      effect: "作ったページは失われるが、DDL はコミットしていないので、インデックスごと消す",
      details: [{ rule: "prepare-ddl-log" }, { rule: "replay-free-tree" }, { rule: "replay-at-startup" }],
    },
    {
      id: "before-commit",
      when: "書き出した後、DDL のコミットの前",
      then: "できたページごと、インデックスを消す",
      figure: (
        <Crash
          held={[
            { name: "バッファプール", text: "作ったページは書き出してある", kind: "plain" },
            WRITTEN,
            NOT_LOGGED,
            UNDONE,
          ]}
          startup={FREED}
          result={GONE}
          label="ページがデータファイルにあっても、DDL はコミットしていないので、起動のときに B+Tree を解放する"
        />
      ),
      effect: "ページがそろっていても、コミットしていない DDL は取り消す",
      details: [{ rule: "replay-free-tree" }, { rule: "replay-at-startup" }],
    },
    {
      id: "after-commit",
      when: "DDL のコミットの後",
      then: "インデックスは失われない",
      figure: (
        <Crash
          held={[
            { name: "バッファプール", text: "後から変えたページ (失われる)", kind: "dirty" },
            WRITTEN,
            { name: "redo ログ", text: "一括ロードの後の変更がある", kind: "disk" },
            { name: "DDL ログ", text: "B+Tree の解放の記録は無い", kind: "off" },
          ]}
          startup={["redo ログにある変更を、", "データファイルから読んだページに適用する"]}
          result="インデックスは残る"
          label="コミットの前にページを書き出してあるので、起動した後もインデックスを使える"
        />
      ),
      effect: "コミットの時点で、作ったページはすべてデータファイルにある",
      details: [{ rule: "flush-before-apply" }],
    },
  ],
  common: ["bulk-load-no-redo"],
};
