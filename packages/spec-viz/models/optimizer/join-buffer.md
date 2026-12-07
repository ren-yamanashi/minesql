---
from:
  - 009_optimizer/optimizer.md#アクセス方法の選択
  - 009_optimizer/optimizer.md#最適化のスイッチ
  - 009_optimizer/optimizer.md#実行計画
at: 走査系を選んだ段には、結合バッファを使う印を付ける
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    J0{"段のアクセス方法が<br/>走査系か"} -- "はい" --> J1{"定数テーブルを除いた<br/>最初の段か"}
    J0 -- "いいえ" --> NJ0["結合バッファを使う<br/>印を付けない"]
    J1 -- "はい" --> NJ1["結合バッファを使う<br/>印を付けない"]
    J1 -- "いいえ" --> J2{"block_nested_loop<br/>が off か"}
    J2 -- "はい" --> NJ2["結合バッファを使う<br/>印を付けない"]
    J2 -- "いいえ" --> JB["結合バッファを使う<br/>印を付ける"]
```
