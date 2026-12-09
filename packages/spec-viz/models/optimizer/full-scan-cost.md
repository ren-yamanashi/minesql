---
from:
  - 009_optimizer/optimizer.md#コストモデル
at: "`全件走査のコスト = "
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 280}}}%%
    PG["クラスタ化インデックスのページ数"] --> F["全件走査のコスト =<br/>クラスタ化インデックスのページ数 × P(1)"]
    P1["P(1)"] --> F
```
