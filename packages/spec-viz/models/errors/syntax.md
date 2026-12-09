---
from:
  - errors/errors.md#構文
drawing: tree
---

```mermaid
flowchart TD
    f1064["1064: `%s near '%-.80s' at line %d`"] -- "1 つ目の `%s`" --> message[" `You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use`"]
    f1064 -- "2 つ目の `%s`" --> rest["文法に合わなかった位置から後ろの文字列"]
    f1064 -- " `%d`" --> line["その位置の行番号 (1 から数える)"]
    f1064 -- "例: `SELEC 1`" --> ex1064[" `You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near 'SELEC 1' at line 1`"]
    f1300["1300: `Invalid %s character string: '%.64s'`"] -- "1 つ目の `%s`" --> charset["文字セットの名前 (`utf8mb4`)"]
    f1300 -- "2 つ目の `%s`" --> bytes["正しくない最初のバイトから最大 3 バイトを、大文字の 16 進数で書いたもの"]
    f1300 -- "例: `SELECT _utf8mb4 X'FF'`" --> ex1300[" `Invalid utf8mb4 character string: 'FF'`"]
```
