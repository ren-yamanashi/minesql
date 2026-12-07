---
from:
  - 010_executor/executor.md#UPDATE と DELETE
at: UPDATE のイテレータは
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 400}}}%%
    R["条件に合う行を読む"] --> B["読んだ行を変更前の行として、<br/>別の行バッファに控える"]
    B --> S["SET の代入を左から順に<br/>1 つずつ評価し、<br/>行バッファのカラムに書く"]
    S --> C{"変わったカラムがあるか"}
    C -- "はい" --> U["ストレージエンジンに更新を要求し、<br/>影響行数に数える"]
    C -- "いいえ" --> X["更新を要求しない"]
```
