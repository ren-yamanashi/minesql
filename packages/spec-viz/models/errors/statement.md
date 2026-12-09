---
from:
  - errors/errors.md#SQL ステートメントの処理
drawing: tree
---

```mermaid
flowchart TD
    session["内部セッションが作るエラー"] --> syntax["構文"]
    session --> names["名前解決"]
    session --> definitions["定義の操作"]
    session --> writes["書き込みの値と制約"]
    session --> locks["ロック"]
    session --> histograms["ヒストグラム"]
    session --> kill["KILL"]
    session --> accounts["アカウントと権限"]
```
