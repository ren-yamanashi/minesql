---
from:
  - 002_connection/reference/connection_handler_spec.md#接続のライフサイクル
at: 認証前 (`accepted`) に受け付けるメッセージ
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    M["認証前 (accepted) の接続がメッセージを受け取る"] --> K{"メッセージの<br/>種類"}
    K -- "CapabilitiesGet / CapabilitiesSet" --> C["capability を取得・設定する"]
    K -- "Connection.Close" --> B["Ok (bye!) を返して閉じる"]
    K -- "AuthenticateStart" --> R{"サーバーが<br/>稼働中か"}
    R -- "はい" --> A["authenticating_first に遷移し、以後のメッセージはセッションへ転送する"]
    R -- "いいえ" --> F["Fatal エラー (ER_X_BAD_MESSAGE、Invalid message) を返して切断する"]
    K -- "Session.Reset" --> I["無視する"]
    K -- "それ以外" --> F
```
