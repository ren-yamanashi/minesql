---
from:
  - 009_optimizer/optimizer.md#コストモデル
at: "`上限 = max(min("
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 300}}}%%
    P10["P(テーブルの行数 / 10)"] --> MIN["min(P(テーブルの行数 / 10),<br/>全件走査のコスト × 3)"]
    F3["全件走査のコスト × 3"] --> MIN
    MIN --> MAX["上限 = max(min(P(テーブルの行数 / 10),<br/>全件走査のコスト × 3), P(2))"]
    P2["P(2)"] --> MAX
```
