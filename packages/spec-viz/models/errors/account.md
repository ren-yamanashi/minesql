---
from:
  - errors/errors.md#アカウントと権限
drawing: tree
---

```mermaid
flowchart TD
    f1396["1396: `Operation %s failed for %.256s`"] -- "1 つ目の `%s`" --> kind["ステートメントの種類"]
    f1396 -- "2 つ目の `%s`" --> account["アカウント"]
    f1396 -- "例: `CREATE USER 'u'@'%'` の重複" --> ex1396c[" `Operation CREATE USER failed for 'u'@'%'`"]
    f1396 -- "例: `DROP USER 'nouser'@'%'`" --> ex1396d[" `Operation DROP USER failed for 'nouser'@'%'`"]
    f1235["1235: `This version of MySQL doesn't yet support '%s'`"] -- " `%s`" --> host1235[" `account host other than '%'`"]
    f1142["1142: `%-.128s command denied to user '%-.48s'@'%-.64s' for table '%-.64s'`"] -- "1 つ目の `%s`" --> privilege["足りない権限の名前 (2 つ以上なら `, ` でつなぐ)"]
    f1142 -- "2 つ目の `%s`" --> user["実行ユーザーの名前"]
    f1142 -- "3 つ目の `%s`" --> host1142["接続元のホスト"]
    f1142 -- "4 つ目の `%s`" --> table["テーブル名"]
    f1142 -- "例" --> ex1142[" `SELECT command denied to user 'u'@'192.168.0.5' for table 't'`"]
    f1142 -- "例 (`ANALYZE TABLE`)" --> ex1142a[" `SELECT, INSERT command denied to user 'u'@'192.168.0.5' for table 't'`"]
    f1044["1044: `Access denied for user '%-.48s'@'%-.64s' to database '%-.192s'`"] -- "ホストの位置" --> host1044["接続元ではなくアカウントのホスト (`%`)"]
    f1044 -- "例" --> ex1044[" `Access denied for user 'u'@'%' to database 'd2'`"]
    f1045["1045 (`GRANT` / `REVOKE`): `Access denied for user '%-.48s'@'%-.64s' (using password: %s)`"] -- "ホストの位置" --> host1045["接続元ではなくアカウントのホスト (`%`)"]
    f1045 -- "例" --> ex1045[" `Access denied for user 'u'@'%' (using password: YES)`"]
    f1227["1227: `Access denied; you need (at least one of) the %-.128s privilege(s) for this operation`"] -- " `%s`" --> privilege1227["足りない権限の名前"]
    f1227 -- "例" --> ex1227[" `Access denied; you need (at least one of) the CREATE USER privilege(s) for this operation`"]
```
