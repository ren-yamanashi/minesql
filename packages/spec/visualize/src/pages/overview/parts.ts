import { itemHref } from "../../item/item-href";
import { MIN_HINT } from "../operate/min-hint";

/** What each part with a name in a picture is. */
export const partTexts = {
  クラスタ化インデックス: "テーブル本体。主キーの順に、行の全カラムを持つ",
  セカンダリインデックス:
    "主キーのほかのカラムで探すための B+Tree。キーのカラムに主キーのカラムを足して、行を一意にする",
  "インデックス ID": "インデックスを区別する番号。どのノードも、ページヘッダーに同じ番号を持つ",
  ルートノードのページ番号:
    "ツリーの高さが変わっても、ルートノードは同じページを使い続ける。ディクショナリの定義が持つ",
  "リーフノード用の segment": "リーフノードのページは、この segment から確保する",
  "ブランチノード用の segment": "ブランチノードのページは、この segment から確保する",
  "B+Tree レベルのラッチ": "ツリー全体の、ノードの数と親子のつながりを守る。ノード 1 つを守るページラッチとは別のもの",
  ノード: "ツリーを作る単位。1 つのノードが 1 ページを使う",
  ルートノード: "一番上のノード。検索はここから始まる。ページ番号は、ツリーがある間は変わらない",
  ブランチノード:
    "レベルが 0 より上のノード。どの子ノードへ降りるかを決めるためのキーを持つ。ルートノードも、下にノードがあればブランチノード",
  リーフノード: "レベルが 0 のノード。テーブルの行 (セカンダリインデックスでは、キーと主キー) を持つ",
  レコード: "ノードに置いた行、またはノードポインタ。ノードの中ではキーの順に繋がる",
  ノードポインタ:
    "ブランチノードのレコード。境界キーと、子ノードのページ番号を持つ。レベルの左端のものは、キーを「最小」(どのキーよりも小さい) とする",
  最小: MIN_HINT,
  ファイルヘッダー: "どのページにもある共通のヘッダー。同じレベルの前後のノードのページ番号を持つ",
  ページヘッダー: "レコードの数、空き領域の先頭、レベルなど、このノードの管理情報を持つ",
  ページディレクトリ: "スロットの並び。ノードの中を二分探索するのに使う",
  スロット:
    "続きのレコードを 8 個まで受け持ち、その最後のレコード (所有者) の位置を持つ。スロット 0 は下端レコードを指し、それより前にレコードが無いので、受け持つのは 1 個だけ",
  下端レコード:
    "どのキーよりも小さいとするレコードで、レコードのリストの始まり。これがあるので、先頭への挿入も「あるレコードの直後に繋ぐ」という同じ処理で済む",
  上端レコード:
    "どのキーよりも大きいとするレコードで、レコードのリストの終わり。最後の行より後ろのギャップのロックは、このレコードに付ける",
  レコードのリスト: "それぞれのレコードが次のレコードの位置を持ち、キーの順に繋がる",
  レコードの領域: "レコードを、キーの順ではなく、場所を確保した順に積む",
  削除で空いたレコードのリスト:
    "消したレコードの場所の繋がり。先頭の場所に入る大きさのレコードを挿入するときに、その場所を使う",
  空き領域: "まだ使っていない場所。レコードの領域とページディレクトリが、両側からここへ伸びる",
  トレーラー: "どのページにもある共通のトレーラー",
} as const;

export type PartName = keyof typeof partTexts;

/** The element of the model whose rules tell more about the part. The header and the trailer of every page have none. */
export const partElements: Partial<Record<PartName, string>> = {
  クラスタ化インデックス: "btree.index",
  セカンダリインデックス: "btree.index",
  "インデックス ID": "btree.index",
  ルートノードのページ番号: "btree.index",
  "リーフノード用の segment": "btree.index",
  "ブランチノード用の segment": "btree.index",
  "B+Tree レベルのラッチ": "btree",
  ノード: "btree.node",
  ルートノード: "btree.node",
  ブランチノード: "btree.node",
  リーフノード: "btree.node",
  レコード: "btree.record",
  ノードポインタ: "btree.record",
  最小: "btree.record",
  ページヘッダー: "btree.node.pageHeader",
  ページディレクトリ: "btree.node.pageDirectory",
  スロット: "btree.node.pageDirectory.slot",
  下端レコード: "btree.record",
  上端レコード: "btree.record",
  レコードのリスト: "btree.node",
  レコードの領域: "btree.node",
  削除で空いたレコードのリスト: "btree.node.freeList",
};

export const rulesHref = (part: PartName): string | undefined => itemHref(`elements.${partElements[part]}`);
