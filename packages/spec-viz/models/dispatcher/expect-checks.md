---
from:
  - 003_dispatcher/command_dispatcher.md#Expect ブロック
  - 003_dispatcher/command_dispatcher.md#構成要素
---

```mermaid
flowchart TD
    R["リクエストを<br/>受け取る"] --> F{"事前判定:<br/>一番内側の<br/>ブロックが<br/>失敗状態か"}
    F -- "はい" --> K{"Expect.Open /<br/>Expect.Close か"}
    K -- "いいえ" --> ER["実行せずに<br/>Error を返す"]
    K -- "はい" --> P["リクエストを<br/>処理する"]
    F -- "いいえ" --> P
    P --> E{"事後判定:<br/>リクエストが<br/>エラーになったか"}
    E -- "はい" --> N{"一番内側の<br/>ブロックが<br/>no_error を<br/>持つか"}
    N -- "はい" --> FS["そのブロックを<br/>失敗状態にする"]
    N -- "いいえ" --> NO["何もしない"]
    E -- "いいえ" --> NO
```
