---
from:
  - 011_storage/003_buffer/buffer_pool.md#ダンプと復元
---

```mermaid
sequenceDiagram
    participant E as ストレージエンジン
    participant L as LRU リスト
    participant F as ib_buffer_pool
    participant G as 背景スレッド
    Note over E,G: 終了時
    E->>L: 先頭から一定の割合 (既定 25%) のブロックのページ ID を取る
    E->>F: 名前に .incomplete を付けたファイルに書き、元の名前に変える
    Note over E,G: 起動時
    G->>F: ページ ID を読む
    G->>G: テーブルスペース ID、ページ番号の順に並べ替える
    G->>L: ページをディスクから読み込んで LRU リストに戻す (開けないテーブルスペースのページは読み飛ばす)
```
