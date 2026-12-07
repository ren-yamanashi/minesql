---
from:
  - 004_session/internal_session.md#X Plugin と内部セッションの境界
at: MySQL の内部セッションは
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 220}}}%%
    IN["classic protocol の<br/>コマンドを受け取る<br/>(X Plugin は SQL の文字列を<br/>毎回 COM_QUERY に包む)"] --> K
    subgraph A["コマンドの受付"]
        K{"コマンドの種別<br/>(26 種類)"}
        K -- "COM_QUERY" --> Z["診断領域をリセットする"]
        Z --> P["文字列を解析する"]
        K -- "COM_INIT_DB" --> I["デフォルトスキーマを<br/>変更する"]
        K -- "COM_RESET_CONNECTION" --> R["セッションを<br/>リセットする"]
        K -- "COM_PING" --> G["生存を確認する"]
    end
    subgraph B["ステートメントの実行"]
        J["種別ごとのフラグ<br/>(前でコミットするか、<br/>後でコミットするか) を見て<br/>暗黙のコミットを判定する"] --> Q{"SQL コマンドを持つか"}
        Q -- "はい" --> E["SQL コマンドを実行する"]
        Q -- "いいえ" --> F["種別ごとの分岐に応じて<br/>処理を呼ぶ<br/>(KILL、BEGIN、COMMIT、<br/>CREATE USER など)"]
    end
    P --> J
```
