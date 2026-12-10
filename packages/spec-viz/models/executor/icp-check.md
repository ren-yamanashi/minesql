---
from:
  - 010_executor/executor.md#テーブルとインデックスの読み取り
at: ストレージエンジンは、セカンダリインデックスのレコードでその条件を判定する
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 400}}}%%
    A["セカンダリインデックスの<br/>レコードを読む"] --> L{"ロック読み取りか"}
    L -- "はい" --> LK["そのレコードに<br/>行ロックを取る"]
    L -- "いいえ (Consistent Read)" --> J
    LK --> J{"渡された条件を<br/>レコードで判定する<br/>(Consistent Read では、<br/>Read View から<br/>見えるかが分からなくても<br/>先に判定する)"}
    J -- "偽" --> NL{"ロック読み取りか"}
    NL -- "はい" --> RL["その行ロックの解放を試みる<br/>(READ COMMITTED で解放される)"]
    NL -- "いいえ" --> NX
    RL --> NX["クラスタ化インデックスを引かずに<br/>次のレコードへ進む<br/>(Consistent Read では、<br/>旧バージョンを作るための<br/>クラスタ化インデックスの参照も省く)"]
    J -- "真" --> CI["クラスタ化インデックスを引く"]
```
