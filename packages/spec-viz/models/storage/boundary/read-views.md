---
from:
  - 011_storage/001_boundary/storage_boundary.md#トランザクション
  - 011_storage/001_boundary/storage_boundary.md#担うこと
at: REPEATABLE READ では、ストレージエンジンは
---

| 分離レベル      | トランザクションの最初の読み取り | 同じトランザクションの以後の読み取り      | `START TRANSACTION WITH CONSISTENT SNAPSHOT` |
| --------------- | -------------------------------- | ----------------------------------------- | -------------------------------------------- |
| REPEATABLE READ | Read View を作る                 | 同じ Read View を使う                     | 開始と同時に Read View を作る                |
| READ COMMITTED  | Read View を作る                 | ステートメントごとに Read View を作り直す | Read View を作らず、警告を返す               |
