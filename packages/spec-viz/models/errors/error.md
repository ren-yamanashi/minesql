---
from:
  - errors/errors.md#エラーの形
drawing: tree
---

```mermaid
flowchart TD
    error["メッセージ `Error`"] --> severity[" `severity`: 深刻度"]
    error --> code[" `code`: エラー番号"]
    error --> state[" `sql_state`: SQLSTATE (5 文字)"]
    error --> msg[" `msg`: メッセージ"]
    severity --> er[" `ERROR`: 実行中のシーケンスを中断し、セッションを続ける"]
    severity --> fa[" `FATAL`: セッションを閉じ、サーバーは接続を閉じる"]
```
