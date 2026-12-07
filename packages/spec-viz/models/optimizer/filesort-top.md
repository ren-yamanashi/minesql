---
from:
  - 009_optimizer/reference/optimizer_spec.md#filesort の上位だけを保持する規則
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 240}}}%%
    A{"全行がメモリに<br/>収まるか"} -- "はい" --> B{"LIMIT < 行数 / 3 か"}
    A -- "いいえ" --> C{"LIMIT + 1 行が<br/>メモリに収まるか"}
    B -- "はい" --> TOP["上位だけを保持する"]
    B -- "いいえ" --> ALL["上位だけを保持しない"]
    C -- "はい" --> TOP
    C -- "いいえ" --> ALL
```
