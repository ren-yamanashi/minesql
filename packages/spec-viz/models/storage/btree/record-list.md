---
from:
  - 011_storage/004_btree/btree.md#レコード
  - 011_storage/004_btree/btree.md#構成要素
---

```mermaid
flowchart LR
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    I["infimum<br/>(起点 99)"] -- "27 = 126 − 99" --> R1["(1, 'ab')<br/>(起点 126)"]
    R1 -- "25 = 151 − 126" --> R2["(2, 'c')<br/>(起点 151)"]
    R2 -- "65497 = (112 − 151) mod 65536" --> S["supremum<br/>(起点 112、<br/>値 0 でリストの終わり)"]
```
