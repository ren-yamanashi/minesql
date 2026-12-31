import type { ScaledItem } from "../ddl-log-operate/explanation";
import { COUNTER, RECORDS } from "./server";

/** What this page leaves out or fixes, against the specification. */
export const scaled: readonly ScaledItem[] = [
  {
    name: "ステートメント",
    real: "行の読み取りも、テーブルの作成・変更・削除も、開いたテーブルか DDL の操作としてストレージエンジンに届く",
    here: "1 つのテーブル t (id INT AUTO_INCREMENT PRIMARY KEY, a INT) への INSERT、UPDATE、DELETE だけ。SELECT は「シミュレーション (SELECT)」で動かす",
  },
  {
    name: "レコードの数とカウンタ",
    real: "テーブルの行の数と、それまでに振った値で変わる",
    here: `クラスタ化インデックスのレコードは ${RECORDS.length} 件で、AUTO_INCREMENT のカウンタは ${COUNTER}。セカンダリインデックスは無い`,
  },
  {
    name: "UPDATE と DELETE の範囲",
    real: "WHERE の条件とオプティマイザが選んだ実行計画で、読むインデックスと範囲が決まる",
    here: "主キーの範囲 id >= 2 AND id <= 3 を、クラスタ化インデックスの昇順の範囲走査で読む。オプティマイザの要求は描かない",
  },
  {
    name: "AUTO_INCREMENT の開始値と増分",
    real: "サーバーが渡す。既定はどちらも 1",
    here: "開始値は 1。増分は、読者が 1 か 10 を選ぶ",
  },
  {
    name: "欲しい数",
    real: "行の数が分からない INSERT では、1 から始めて予約のたびに倍にする",
    here: "VALUES の行の数が分かる INSERT だけ",
  },
  {
    name: "カラムの型の最大値",
    real: "予約がカラムの型の最大値に届くと、カウンタは最大値で止まる",
    here: "届かない",
  },
  {
    name: "テーブルキャッシュ",
    real: "未使用の開いたテーブルがあれば、開く操作を要求せずに使う。その開いたテーブルは、前に予約したときの開始値と増分を持っている",
    here: "いつも初めて開く。開いたテーブルは、開始値と増分を持たずに始まる",
  },
  {
    name: "分離レベル",
    real: "READ COMMITTED も選べる",
    here: "REPEATABLE READ だけ",
  },
  {
    name: "行ロック",
    real: "レコードの間のギャップにも取る。自分が挿入・更新したレコードには、ロックを作らずに、排他のロックを持つものとして扱う (暗黙のロック)。REPEATABLE READ のステートメントのロールバックは、戻すレコードの暗黙のロックを、戻す前に通常の行ロックに変える",
    here: "UPDATE と DELETE が読んだレコードと、INSERT の重複の検査でキーが一致したレコードに印を付ける。ロックの種類は分けない。暗黙のロックは、通常の行ロックに変えたものも描かない",
  },
  {
    name: "エラーと待ち",
    real: "外部キーの違反、ロック待ちのタイムアウト、デッドロックでも、行を読み書きする操作がエラーを返す",
    here: "重複キーだけ。ほかのセッションは無く、行ロックは待たずに取れる。外部キーは無い",
  },
  {
    name: "ステートメントのロールバック",
    real: "デッドロックでは、ストレージエンジンがトランザクション全体を戻す",
    here: "重複キーのエラーで、ステートメントだけを戻す",
  },
  {
    name: "ストレージエンジンの中の処理",
    real: "行の変更では、undo ログレコードを書いてからバッファプールのページを変える。その変更の redo ログレコードは、ログバッファに書く。コミットで redo ログをフラッシュする。削除マークの付いたレコードは、後でパージが消す",
    here: "クラスタ化インデックスのレコードの変化だけを描く",
  },
  {
    name: "BEGIN の中のステートメント",
    real: "トランザクションは、コミットかロールバックまで、複数のステートメントをまたいで続く",
    here: "BEGIN の後のステートメントは 1 つだけ",
  },
];
