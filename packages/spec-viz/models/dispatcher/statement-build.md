---
from:
  - 003_dispatcher/reference/command_dispatcher_spec.md#ステートメントの組み立て (args の埋め込み)
---

```mermaid
flowchart TD
    S["stmt の<br/>文字列を置く"] --> A{"埋め込んで<br/>いない args<br/>の要素が<br/>残っているか"}
    A -- "いいえ" --> PASS["できた<br/>文字列だけを<br/>内部セッション<br/>に渡す。<br/>args が<br/>プレースホルダ<br/>より少なくても<br/>検査せず、<br/>残った ? を<br/>含んだまま渡す<br/>(パーサーの<br/>構文エラー<br/>になる)"]
    A -- "はい" --> SC{"次の要素が<br/>Scalar で<br/>(Array でも<br/>Object でもなく)、<br/>種類に<br/>対応する値が<br/>あるか"}
    SC -- "いいえ" --> E1["Error を返す<br/>(ER_X_INVALID_PROTOCOL_DATA)"]
    SC -- "はい" --> FIND["次の<br/>プレースホルダ<br/>? を探す。<br/>引用符 (' と<br/>二重引用符)、<br/>識別子の引用<br/>(`)、<br/>コメント<br/>(/* */、<br/>-- (後ろに空白)、<br/>#)<br/>の内側にある ? は<br/>プレースホルダ<br/>として扱わない"]
    FIND --> F{"? が<br/>見つかったか"}
    F -- "いいえ" --> E2["Error を返す<br/>(ER_X_CMD_NUM_ARGUMENTS)"]
    F -- "はい" --> PUT["その ? を、<br/>要素の種類<br/>ごとの<br/>埋め込み方で<br/>置き換える"]
    PUT --> A
```
