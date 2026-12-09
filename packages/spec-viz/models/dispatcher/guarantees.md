---
from:
  - 003_dispatcher/command_dispatcher.md#ディスパッチャが保証する規則
drawing: tree
---

```mermaid
flowchart TD
    rules["メッセージのやり取りの規則<br/>(サーバーが満たすべき義務)"] --> term["1 つのリクエストには必ず<br/>1 つの終端メッセージ<br/>(`StmtExecuteOk` または `Error`)<br/>を返す"]
    rules --> order["レスポンスの列は<br/>リクエストの順に返す"]
    rules --> send["リザルトセット、<br/>警告の Notice、<br/>実行ステータスの Notice、<br/>終端メッセージの順に送る"]
    rules --> severity["エラーの深刻度は、<br/>`Error` を送る<br/>ディスパッチャが決める"]
    term --> failed["リクエストが失敗した場合も、<br/>Expect ブロックで<br/>拒否された場合も、<br/>終端メッセージは<br/>`Error` になる"]
```
