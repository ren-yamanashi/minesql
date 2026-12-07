---
from:
  - 011_storage/005_redo/redo_log.md#構成要素
---

```mermaid
classDiagram
    direction LR
    class MTR["mini-transaction"] {
        取ったラッチの一覧
        変えたページの一覧
    }
    class REC["redo ログレコード"] {
        型
        テーブルスペース ID
        ページ番号
        型ごとの中身
    }
    class LB["ログバッファ"] {
        書き込みが済んだ LSN
        同期が済んだ LSN
    }
    class LF["redo ログファイル"]
    class FH["ファイルヘッダー"] {
        形式の識別子
    }
    class CF["チェックポイントの欄"]
    class BLK["ログブロック (512 バイト)"] {
        ヘッダー
        データ部
        チェックサム
    }
    MTR "1" o-- "0..*" REC : 溜める
    LF *-- FH
    FH "1" *-- "2" CF
    LF "1" *-- "0..*" BLK : ファイルを 512 バイトに区切る
```
