---
from:
  - 011_storage/010_recovery/recovery.md#構成要素
  - 011_storage/010_recovery/recovery.md#動的メタデータの控え
---

```mermaid
classDiagram
    direction LR
    class Hash["redo ログレコードのハッシュ"] {
        <<クラッシュリカバリの間だけある>>
        ページごとに集めた redo ログレコード
        上限の大きさ
    }
    class Trx["復元したトランザクション"] {
        進行中かコミット済みか
        ディクショナリを変更していたかの印
    }
    class Rollback["背景でのロールバックのスレッド"]
    class Meta["動的メタデータの控え"] {
        minesql スキーマの隠しテーブル
    }
    class Row["テーブルごとの行"] {
        バージョン
        インデックスの破損の印
        AUTO_INCREMENT のカウンタ
    }
    class Force["リカバリを強制する段階"] {
        値: 0〜6
    }
    Meta "1" *-- "0..*" Row
```
