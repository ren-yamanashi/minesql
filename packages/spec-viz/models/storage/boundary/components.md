---
from:
  - 011_storage/001_boundary/storage_boundary.md#構成要素
  - 011_storage/001_boundary/storage_boundary.md#開いたテーブル
  - 011_storage/001_boundary/storage_boundary.md#担うこと
---

```mermaid
classDiagram
    class 内部セッション
    class テーブル
    class 内部形式 {
        カラムの型と長さ
        インデックスのキーの構成
        外部キー
    }
    class 開いたテーブル {
        走査の現在位置
    }
    class トランザクション {
        状態: 未開始か進行中
        Read View
        持っている行ロック
        undo ログ
    }
    class 統計 {
        行数
        インデックスごとのキー値の種類数
    }
    class DDLログ["DDL ログ"] {
        進行中の DDL の、トランザクションで戻せない操作の記録
    }
    class カウンタ["AUTO_INCREMENT のカウンタ"] {
        次に振る値
    }
    内部セッション "1" -- "1" トランザクション : 内部セッションごとに 1 つ
    内部セッション -- 開いたテーブル : テーブルを開いた内部セッションごとに 1 つ
    テーブル -- 開いたテーブル
    開いたテーブル --> 内部形式 : 持つ
    テーブル -- 内部形式 : 定義から組み立て、閉じても保持する
    テーブル -- 統計 : テーブルごと
    テーブル "1" -- "0..1" カウンタ : AUTO_INCREMENT のカラムを持つテーブルごとに 1 つ
```
