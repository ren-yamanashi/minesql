---
from:
  - 010_executor/executor.md#ソートバッファと一時ファイル
  - 010_executor/executor.md#ORDER BY と LIMIT
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 400}}}%%
    L{"文に LIMIT があるか"}
    L -- "いいえ" --> NO["優先度キューを使わない"]
    L -- "はい" --> K["上位の行数 = LIMIT の行数 + OFFSET の行数<br/>入る組の数 = ソートバッファの大きさ<br/>/ (1 組の最大の大きさ + 8)"]
    K --> E{"推定行数 < 入る組の数 か<br/>(子の行が全部<br/>ソートバッファに収まるか)"}
    E -- "はい" --> T{"上位の行数 < 推定行数 / 3 か"}
    T -- "はい" --> YES["優先度キューを使う"]
    T -- "いいえ" --> ALL["全部を並べ替える"]
    E -- "いいえ" --> U{"上位の行数 + 1 < 入る組の数 か"}
    U -- "はい" --> YES
    U -- "いいえ" --> NO
```
