---
from:
  - 011_storage/005_redo/redo_log.md#redo ログレコード
  - 011_storage/005_redo/redo_log.md#担わないこと
  - 011_storage/005_redo/redo_log.md#MySQL の設計の要点
  - 011_storage/005_redo/redo_log.md#MineSQL の設計の要点
---

```yaml
links:
  left:
    title: 型の種類
    items:
      - &write "ページ内の書き込み: 1 / 2 / 4 / 8 バイトの書き込み、任意の長さの書き込み"
      - &index "インデックスページの操作: レコードの挿入、クラスタ化インデックスの削除マーク、レコードの削除、その場での更新"
      - &split "分割とマージのための操作: 末尾のレコードのコピー、先頭からの削除、末尾の削除、再編成"
      - &page セカンダリインデックスの削除マーク、最小レコードの印、ページの作成、ページの初期化
      - &undo "undo ページの操作: undo ログレコードの挿入、末尾の消去、ページの初期化、ヘッダーの作成と再利用"
      - &file ファイルの作成、名前の変更、削除、伸長
      - &end 区切りと、今のファイルを早く埋めて次のファイルへ進めるための詰め物
      - &meta "動的メタデータ: AUTO_INCREMENT のカウンタと、インデックスの破損の印"
      - &load インデックスの一括ロードの印 (バックアップのための記録で、クラッシュリカバリでは読み飛ばす)
      - 8.0.27 以前の形のインデックスページの操作、圧縮ページ、空間インデックス、SDI、変更バッファのビットマップの初期化、テスト用
  right:
    title: DYNAMIC のテーブルで書く型
    items:
      - 1 バイトの書き込み
      - 2 バイトの書き込み
      - 4 バイトの書き込み
      - 8 バイトの書き込み
      - 任意の長さの書き込み
      - レコードの挿入
      - クラスタ化インデックスの削除マーク
      - レコードの削除
      - その場での更新
      - 末尾のレコードのコピー
      - 先頭からの削除
      - 末尾の削除
      - 再編成
      - セカンダリインデックスの削除マーク
      - 最小レコードの印
      - ページの作成
      - ページの初期化
      - undo ログレコードの挿入
      - undo ページの末尾の消去
      - undo ページの初期化
      - undo ログヘッダーの作成
      - undo ログヘッダーの再利用
      - ファイルの作成
      - ファイルの名前の変更
      - ファイルの削除
      - ファイルの伸長
      - 区切り
      - 詰め物
      - 動的メタデータ
      - インデックスの一括ロードの印
  lines:
    - { left: *write, right: 1 バイトの書き込み }
    - { left: *write, right: 2 バイトの書き込み }
    - { left: *write, right: 4 バイトの書き込み }
    - { left: *write, right: 8 バイトの書き込み }
    - { left: *write, right: 任意の長さの書き込み }
    - { left: *index, right: レコードの挿入 }
    - { left: *index, right: クラスタ化インデックスの削除マーク }
    - { left: *index, right: レコードの削除 }
    - { left: *index, right: その場での更新 }
    - { left: *split, right: 末尾のレコードのコピー }
    - { left: *split, right: 先頭からの削除 }
    - { left: *split, right: 末尾の削除 }
    - { left: *split, right: 再編成 }
    - { left: *page, right: セカンダリインデックスの削除マーク }
    - { left: *page, right: 最小レコードの印 }
    - { left: *page, right: ページの作成 }
    - { left: *page, right: ページの初期化 }
    - { left: *undo, right: undo ログレコードの挿入 }
    - { left: *undo, right: undo ページの末尾の消去 }
    - { left: *undo, right: undo ページの初期化 }
    - { left: *undo, right: undo ログヘッダーの作成 }
    - { left: *undo, right: undo ログヘッダーの再利用 }
    - { left: *file, right: ファイルの作成 }
    - { left: *file, right: ファイルの名前の変更 }
    - { left: *file, right: ファイルの削除 }
    - { left: *file, right: ファイルの伸長 }
    - { left: *end, right: 区切り }
    - { left: *end, right: 詰め物 }
    - { left: *meta, right: 動的メタデータ }
    - { left: *load, right: インデックスの一括ロードの印 }
```
