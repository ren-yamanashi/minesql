---
from:
  - 003_dispatcher/reference/command_dispatcher_spec.md#Expect ブロック
at: "事前判定:"
---

```mermaid
flowchart TD
    R["リクエストを<br/>受け取る"] --> F{"事前判定:<br/>一番内側の<br/>ブロックが<br/>失敗状態か"}
    F -- "はい" --> K{"Expect.Open /<br/>Expect.Close<br/>か"}
    K -- "いいえ" --> RJ["そのブロックの<br/>失敗理由の<br/>Error で<br/>拒否する"]
    K -- "はい" --> P["リクエストを<br/>処理する"]
    F -- "いいえ" --> P
    P --> E{"事後判定:<br/>リクエストが<br/>エラーに<br/>なったか"}
    E -- "いいえ" --> NO["何もしない"]
    E -- "はい" --> N{"一番内側の<br/>ブロックが<br/>no_error を<br/>持つか"}
    N -- "いいえ" --> NO
    N -- "はい" --> Y{"そのブロック<br/>がまだ<br/>失敗して<br/>いないか"}
    Y -- "いいえ" --> NO
    Y -- "はい" --> FS["そのブロックを<br/>失敗状態にする<br/>(失敗の理由:<br/>ER_X_EXPECT_NO_ERROR_FAILED、<br/>メッセージ:<br/>Expectation failed: no_error)"]
```
