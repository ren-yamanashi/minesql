---
from:
  - 011_storage/006_undo/undo_log.md#構成要素
  - 011_storage/006_undo/undo_log.md#ロールバックセグメントと undo スロット
  - 011_storage/006_undo/undo_log.md#undo ログ
  - 011_storage/006_undo/undo_log.md#undo ログレコード
  - 011_storage/006_undo/undo_log.md#Read View
---

```mermaid
classDiagram
    class UndoTablespace["undo テーブルスペース"]
    class RollbackSegment["ロールバックセグメント"] {
        ページ数
    }
    class UndoSlot["undo スロット"]
    class UndoLog["undo ログ"] {
        トランザクション ID
        トランザクション番号
        削除マークを含むかの印
    }
    class InsertUndoLog["挿入 undo ログ"]
    class UpdateUndoLog["更新 undo ログ"]
    class UndoPage["undo ページ"] {
        ログの種類
        空きの位置
    }
    class UndoLogRecord["undo ログレコード"] {
        変更前の値
    }
    class HistoryList["History List"]
    class RollPointer["ロールバックポインタ"] {
        挿入 undo ログかの印
        undo テーブルスペースの番号
        ページ番号
        ページ内の位置
    }
    class ClusteredRecord["クラスタ化インデックスのレコード"]
    class ReadView["Read View"] {
        見えない下限 : 作った時点で次に振るトランザクション ID
        必ず見える上限 : 作った時点で進行中だったトランザクション ID の最小値
        作ったトランザクションの ID
        作った時点で進行中だった読み書きトランザクションの ID の一覧
        パージのためのトランザクション番号の下限
    }
    UndoTablespace "1" *-- "*" RollbackSegment
    RollbackSegment "1" *-- "1024" UndoSlot
    UndoSlot --> "0..1" UndoLog : 先頭ページを指す
    UndoLog <|-- InsertUndoLog
    UndoLog <|-- UpdateUndoLog
    UndoLog "1" *-- "*" UndoPage
    UndoLog "1" *-- "*" UndoLogRecord
    RollbackSegment "1" *-- "1" HistoryList : base node
    HistoryList o-- "*" UpdateUndoLog : コミットの順
    ClusteredRecord *-- "1" RollPointer
    RollPointer --> "1" UndoLogRecord : 最新の位置
```
