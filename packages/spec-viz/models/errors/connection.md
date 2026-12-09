---
from:
  - errors/errors.md#接続と capability
drawing: tree
---

```mermaid
flowchart TD
    f5001["5001: `Capability prepare failed for '%s'`"] -- " `%s`" --> n5001["capability の名前"]
    f5001 -- "例: `tls` に `false` を設定する" --> ex5001[" `Capability prepare failed for 'tls'`"]
    f5002["5002: `Capability '%s' doesn't exist`"] -- " `%s`" --> n5002["capability の名前"]
    f5019["5019: `Duplicated capability: '%s'`"] -- " `%s`" --> n5019["capability の名前"]
```
