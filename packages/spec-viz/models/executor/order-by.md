---
from:
  - 010_executor/executor.md#ORDER BY と LIMIT
outside:
  A: optimizer
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 400}}}%%
    A{"インデックスの順で<br/>ORDER BY を満たせると<br/>オプティマイザが判断したか"}
    A -- "はい" --> N["エグゼキュータは並べ替えない<br/>(DESC の項目は、インデックスの<br/>逆順の走査か逆順の範囲走査で満たす)"]
    A -- "いいえ" --> S["ソートのイテレータが、<br/>子の行 (結合の結果を含む) を<br/>filesort で並べ替える"]
```
