---
from:
  - 010_executor/executor.md#テーブルとインデックスの読み取り
drawing: tree
---

```mermaid
flowchart TD
    IM["インデックスマージ"] --> ORD["行の位置 (主キー) の順に<br/>レコードを返す範囲走査を合わせるもの"]
    IM --> UNO["行の位置の順に並ばない<br/>範囲走査を合わせるもの"]
    ORD --> INT["積"]
    ORD --> UNI["和"]
    UNO --> SU["ソートして和"]
```
