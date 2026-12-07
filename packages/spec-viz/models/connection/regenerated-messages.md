---
from:
  - 002_connection/reference/connection_handler_spec.md#接続のライフサイクル
at: セッションの再生成
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    M["セッション再生成後 (accepted_with_session) の接続がメッセージを受け取る"] --> K{"CapabilitiesSet<br/>か"}
    K -- "はい" --> C{"session_connect_attrs<br/>だけか"}
    C -- "はい" --> CS["接続が処理し、セッションには渡さない"]
    C -- "いいえ" --> CF["Fatal エラーを返すだけで、接続は閉じない (クライアントが FATAL の規約どおり閉じるのを待つ)"]
    K -- "いいえ" --> S{"セッションの<br/>状態"}
    S -- "authenticating (再認証の前)" --> A{"認証<br/>メッセージか"}
    A -- "はい" --> AU["セッションが認証を進める"]
    A -- "いいえ" --> F["Fatal エラーを返して切断する"]
    S -- "ready (再認証の後)" --> RD["セッションが処理する (接続の状態は accepted_with_session のまま)"]
```
