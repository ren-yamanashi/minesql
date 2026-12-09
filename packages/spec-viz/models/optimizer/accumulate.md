---
from:
  - 009_optimizer/optimizer.md#コストモデル
at: "`行数 = 前の段の行数"
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 280}}}%%
    R["行数 = 前の段の行数<br/>× 1 回あたりの行数"] --> C["コスト = 前の段のコスト<br/>+ 読み取りのコスト + 0.1 × 行数"]
    C --> F["行数 = 行数 × フィルタ率"]
```
