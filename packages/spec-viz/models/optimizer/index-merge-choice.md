---
from:
  - 009_optimizer/reference/optimizer_spec.md#インデックスマージの採否
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 240}}}%%
    A{"インデックスマージの候補が、<br/>範囲オプティマイザの<br/>基準より安いか"} -- "いいえ" --> NO["採らない"]
    A -- "はい" --> B{"他の範囲走査の候補より<br/>安いか"}
    B -- "はい" --> YES["採る"]
    B -- "いいえ" --> NO
```
