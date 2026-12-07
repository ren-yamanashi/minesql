---
from:
  - 009_optimizer/optimizer.md#区間の木
  - 009_optimizer/optimizer.md#最適化のスイッチ
at: 範囲走査で主キー以外の非カバリングのインデックスを使うとき
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 240}}}%%
    S["範囲走査で、主キー以外の<br/>非カバリングのインデックスを使う"] --> A{"mrr が off か"}
    A -- "はい" --> NO["MRR を使わない"]
    A -- "いいえ" --> B{"並べ替えを省くために<br/>順序が要る範囲走査か"}
    B -- "はい" --> NO
    B -- "いいえ" --> C{"mrr_cost_based が off か"}
    C -- "はい" --> YES["MRR を使う"]
    C -- "いいえ" --> D{"クラスタ化インデックスの<br/>大きさがバッファプール<br/>以上か"}
    D -- "いいえ" --> NO
    D -- "はい" --> E{"読む行数が<br/>50 を超えるか"}
    E -- "いいえ" --> NO
    E -- "はい" --> F["MRR をコストで選ぶ"]
```
