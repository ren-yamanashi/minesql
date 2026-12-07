---
from:
  - 003_dispatcher/reference/command_dispatcher_spec.md#Expect ブロック
at: "`Expect.Open`"
---

```mermaid
flowchart TD
    O["Expect.Open<br/>を受け取る"] --> F{"失敗中の<br/>ブロックの<br/>中か"}
    F -- "はい" --> FP["失敗状態の<br/>ブロックを積む<br/>(対応する<br/>Close で正しく<br/>取り出せる<br/>ように)"]
    FP --> FE["Error を返す"]
    F -- "いいえ" --> OP{"op"}
    OP -- "EXPECT_CTX_COPY_PREV<br/>(既定)" --> CP["外側の<br/>ブロックの<br/>条件を<br/>引き継ぐ"]
    OP -- "EXPECT_CTX_EMPTY" --> EM["空の条件<br/>から始める"]
    CP --> C{"適用して<br/>いない cond<br/>の要素が<br/>残って<br/>いるか"}
    EM --> C
    C -- "はい" --> K{"条件の<br/>種類"}
    K -- "no_error" --> V{"no_error<br/>の値"}
    K -- "未知の条件" --> E1["ブロックを<br/>積まずに<br/>Error を返す<br/>(ER_X_EXPECT_BAD_CONDITION、<br/>メッセージ:<br/>Unknown condition key: %u)"]
    V -- "1 または空" --> ON["no_error を<br/>有効にする"]
    V -- "0" --> OFF["no_error を<br/>無効にする"]
    V -- "それ以外" --> E2["ブロックを<br/>積まずに<br/>Error を返す<br/>(ER_X_EXPECT_BAD_CONDITION_VALUE)"]
    ON --> C
    OFF --> C
    C -- "いいえ" --> PUSH["ブロックを<br/>積む"]
    PUSH --> OK["Ok を返す"]
```
