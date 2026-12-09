---
from:
  - errors/errors.md#ディスパッチャ
drawing: tree
---

```mermaid
flowchart TD
    f5157["5157: `Invalid %s command %s`"] -- "1 つ目の `%s`" --> namespace[" `mysqlx`"]
    f5157 -- "2 つ目の `%s`" --> command["コマンド名"]
    f5157 -- "例" --> ex[" `Invalid mysqlx command foo`"]
    f1094["1094: `Unknown MySQLx client id %s`"] -- " `%s`" --> id1094[" `kill_client` の `id` の値"]
    f1095["1095: `Cannot kill client %s`"] -- " `%s`" --> id1095[" `kill_client` の `id` の値"]
```
