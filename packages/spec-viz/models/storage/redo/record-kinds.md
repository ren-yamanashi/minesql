---
from:
  - 011_storage/005_redo/redo_log.md#redo ログレコード
  - 011_storage/005_redo/redo_log.md#担わないこと
  - 011_storage/005_redo/redo_log.md#MySQL の設計の要点
  - 011_storage/005_redo/redo_log.md#MineSQL の設計の要点
drawing: tree
---

```mermaid
flowchart TD
    kind["型"] --> write["ページ内の書き込み: 1 / 2 / 4 / 8 バイトの書き込み、任意の長さの書き込み"]
    write --> write1["1 バイトの書き込み"]
    write --> write2["2 バイトの書き込み"]
    write --> write4["4 バイトの書き込み"]
    write --> write8["8 バイトの書き込み"]
    write --> writeAny["任意の長さの書き込み"]
    kind --> index["インデックスページの操作: レコードの挿入、クラスタ化インデックスの削除マーク、レコードの削除、その場での更新"]
    index --> insert["レコードの挿入"]
    index --> clustMark["クラスタ化インデックスの削除マーク"]
    index --> delete["レコードの削除"]
    index --> update["その場での更新"]
    kind --> split["分割とマージのための操作: 末尾のレコードのコピー、先頭からの削除、末尾の削除、再編成"]
    split --> copyEnd["末尾のレコードのコピー"]
    split --> deleteHead["先頭からの削除"]
    split --> deleteEnd["末尾の削除"]
    split --> reorganize["再編成"]
    kind --> page["セカンダリインデックスの削除マーク、最小レコードの印、ページの作成、ページの初期化"]
    page --> secMark["セカンダリインデックスの削除マーク"]
    page --> minRec["最小レコードの印"]
    page --> pageCreate["ページの作成"]
    page --> pageInit["ページの初期化"]
    kind --> undo["undo ページの操作: undo ログレコードの挿入、末尾の消去、ページの初期化、ヘッダーの作成と再利用"]
    undo --> undoInsert["undo ログレコードの挿入"]
    undo --> undoErase["undo ページの末尾の消去"]
    undo --> undoInit["undo ページの初期化"]
    undo --> undoCreate["undo ログヘッダーの作成"]
    undo --> undoReuse["undo ログヘッダーの再利用"]
    kind --> file["ファイルの作成、名前の変更、削除、伸長"]
    file --> fileCreate["ファイルの作成"]
    file --> fileRename["ファイルの名前の変更"]
    file --> fileDelete["ファイルの削除"]
    file --> fileExtend["ファイルの伸長"]
    kind --> close["区切りと、今のファイルを早く埋めて次のファイルへ進めるための詰め物"]
    close --> separator["区切り"]
    close --> padding["詰め物"]
    kind --> meta["動的メタデータ: インデックスの破損の印と AUTO_INCREMENT のカウンタ"]
    meta --> metaType["動的メタデータ"]
    kind --> load["インデックスの一括ロードの印 (バックアップのための記録で、クラッシュリカバリでは読み飛ばす)"]
    load --> loadMark["インデックスの一括ロードの印"]
    kind -.-> old["8.0.27 以前の形のインデックスページの操作、圧縮ページ、空間インデックス、SDI、変更バッファのビットマップの初期化、テスト用"]
```
