---
from:
  - 008_prepare/prepare.md#プリペアと実行の分離
  - 008_prepare/prepare.md#処理の流れ
at: この形に至った経緯
---

```mermaid
flowchart LR
    %%{init: {"flowchart": {"wrappingWidth": 400}}}%%
    U["未プリペア"] -- "プリペア" --> P["プリペア済み"]
    P -- "実行" --> X["実行済み"]
```
