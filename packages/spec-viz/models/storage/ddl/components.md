---
from:
  - 011_storage/009_ddl/ddl.md#構成要素
---

```mermaid
classDiagram
    class DdlLog["DDL ログ"] {
        minesql スキーマの隠しテーブル
        主キー: 記録の ID
        セカンダリインデックス: スレッドの ID
        記録の ID を振る AUTO_INCREMENT のカウンタ
    }
    class DdlLogRecord["記録"] {
        記録の ID
        種類
        DDL を行ったスレッドの ID
        テーブルスペース ID
        ルートのページ番号
        インデックス ID
        テーブル ID
        変更前と変更後のファイルのパス
    }
    class RowLog["行ログ"]
    class MemoryBlock["メモリのブロック"]
    class RowLogFile["一時ファイル"] {
        ブロックから溢れた分
    }
    class BuiltIndex["作るインデックス"]
    class RebuiltTable["作り直すテーブル"]
    class SortFile["インデックスの構築の一時ファイル"] {
        走査で集めたエントリー
    }
    class CopyTable["COPY の中間テーブル"]
    class CopyMark["中間テーブルの印"]
    DdlLog "1" *-- "0..*" DdlLogRecord : 1 行に 1 件
    BuiltIndex "1" -- "1" RowLog : 作るインデックスごとに 1 つ
    RebuiltTable "1" -- "1" RowLog : 作り直すテーブルに 1 つ
    RowLog *-- MemoryBlock
    RowLog *-- RowLogFile
    CopyTable -- CopyMark : 挿入で undo ログと行ロックを省く
```
