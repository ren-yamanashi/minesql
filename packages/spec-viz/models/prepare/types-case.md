---
from:
  - 008_prepare/type_rules.md#演算子の結果の型と評価
at: 単純 CASE
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 400}}}%%
    S["CASE を評価する"] --> K{"CASE の書き方"}
    K -- "単純 CASE:<br/>CASE x WHEN v1<br/>THEN r1 ..." --> W1{"x と比べていない<br/>WHEN が残っているか"}
    W1 -- "はい" --> P["x と、前から次の WHEN の値の組で<br/>比べる型を、= と同じ規則で決める"]
    P --> V{"等しいか"}
    V -- "はい" --> T1["その WHEN の THEN の値を返す"]
    V -- "いいえ" --> N1["次の WHEN に進む"]
    N1 --> W1
    W1 -- "いいえ" --> E1["ELSE の値を返す"]
    K -- "検索 CASE:<br/>CASE WHEN c1<br/>THEN r1 ..." --> W2{"評価していない<br/>WHEN が残っているか"}
    W2 -- "はい" --> C{"前から次の WHEN の<br/>条件が真か"}
    C -- "はい" --> T2["その WHEN の THEN の値を返す"]
    C -- "いいえ" --> N2["次の WHEN に進む"]
    N2 --> W2
    W2 -- "いいえ" --> E2["ELSE の値を返す"]
```
