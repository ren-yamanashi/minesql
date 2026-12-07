---
from:
  - 005_parser/sql_parser.md#MineSQL で対応する構文の方針
drawing: tree
tags:
  case:
    - MySQL の構文と違えるもの
---

```mermaid
flowchart TD
    accepted["対応するステートメント"]
    accepted --> select["SELECT (INNER JOIN、ORDER BY、LIMIT、FOR UPDATE / FOR SHARE を含む)"]
    accepted --> dml["INSERT / UPDATE / DELETE"]
    accepted --> table["CREATE TABLE / ALTER TABLE / DROP TABLE"]
    table --> index["CREATE INDEX / DROP INDEX (ALTER TABLE の別表記)"]
    accepted --> rename["RENAME TABLE"]
    accepted --> schema["CREATE SCHEMA / DROP SCHEMA / USE"]
    accepted --> transaction["トランザクション制御"]
    accepted --> account["アカウント管理ステートメントと GRANT / REVOKE"]
    accepted --> kill["KILL [CONNECTION] id"]
    accepted --> analyze["ANALYZE TABLE"]
    rejected["構文エラーにするもの"]
    rejected -.-> unsupported["実装しない機能に付随する構文"]
    rejected -.-> compatible["後方互換のためだけの別表記"]
    rejected -.-> subquery["サブクエリ"]
    rejected -.-> case["ELSE のない CASE"]
```
