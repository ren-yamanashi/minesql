---
from:
  - 001_protocol/reference/message_spec.md#認証 (セッション確立)
  - 001_protocol/communication_flow.md#3. 認証 (セッション確立)
---

```mermaid
sequenceDiagram
    participant C as クライアント
    participant S as サーバー
    C->>S: AuthenticateStart (mech_name、auth_data、initial_response)
    opt メカニズムによっては、追加の認証データを交換する
        S-->>C: メカニズムによっては AuthenticateContinue (auth_data)
        C->>S: メカニズムによっては AuthenticateContinue (auth_data)
    end
    alt 成功
        S-->>C: 成功なら AuthenticateOk (auth_data)
    else 失敗
        S-->>C: 失敗なら Error
    end
```
