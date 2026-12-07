---
from:
  - 011_storage/003_buffer/buffer_pool.md#フリーリストと LRU リスト
  - 011_storage/003_buffer/buffer_pool.md#midpoint 挿入と昇格までの猶予
at: Old Sublist のブロックにアクセスがあると
---

```mermaid
flowchart TD
    A["LRU リストのブロックにアクセスがある"] --> S{"ブロックはどちらにあるか"}
    S -- "Old Sublist" --> L{"大きな走査の一部として読むページか"}
    L -- "はい" --> K["動かさない"]
    L -- "いいえ" --> E{"追い出しが<br/>1 度でも起きたか"}
    E -- "起きていない" --> K
    E -- "起きた" --> T{"最初のアクセスから<br/>1 秒以上たったか"}
    T -- "はい" --> P["New Sublist の先頭に昇格させる"]
    T -- "いいえ" --> K
    S -- "New Sublist" --> N{"追い出しの数 ≥<br/>ブロック数 ×<br/>(1024 − 378) /<br/>(1024 × 4) か"}
    N -- "はい" --> H["先頭へ動かす"]
    N -- "いいえ" --> K
```
