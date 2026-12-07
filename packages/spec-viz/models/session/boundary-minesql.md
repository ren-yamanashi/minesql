---
from:
  - 004_session/internal_session.md#X Plugin と内部セッションの境界
  - 004_session/internal_session.md#担わないこと
at: MineSQL との違いは 2 つ
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 220}}}%%
    S["SQL の文字列を受け取る"] --> P["SQL パーサーを呼ぶ"]
    P --> PR["SQL コマンドを<br/>プリペアする"]
    PR --> EX["SQL コマンドを実行する"]
    H["コネクションハンドラーから<br/>セッションのリセットを<br/>依頼される"] --> R["セッションをリセットする"]
```
