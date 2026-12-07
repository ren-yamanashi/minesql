---
from:
  - 011_storage/010_recovery/recovery.md#redo ログの適用
  - 011_storage/010_recovery/recovery.md#MySQL の設計の要点
at: 解析は、最初に見つけた
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    S["ブロックのヘッダーの<br/>最初の mini-transaction の<br/>開始位置の欄から、<br/>解析を始める位置を求める"] --> R["複数の redo ログレコードからなる<br/>mini-transaction は、<br/>終わりの印のレコードまで読む"]
    R --> A{"終わりの印まで<br/>読めたか"}
    A -- "はい" --> H["その redo ログレコードを、<br/>ページごとのハッシュに入れる"]
    H --> R
    A -- "いいえ" --> N["終わりの印まで読めずに<br/>redo ログが終わったので、<br/>その mini-transaction は<br/>適用しない"]
```
