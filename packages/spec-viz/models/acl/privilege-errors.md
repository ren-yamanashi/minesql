---
from:
  - 007_acl/acl.md#権限の検査の規則
---

```yaml
joins:
  from: 007_acl/acl.md#権限の検査の規則
  to: 007_acl/acl.md#権限の検査の規則 2
  items:
    "`SELECT`": ["`SELECT`"]
    "`CREATE TABLE`": ["`SELECT`", "`CREATE SCHEMA`"]
    "`ALTER TABLE`": ["`SELECT`"]
    外部キー: ["`SELECT`"]
    "`CREATE INDEX`": ["`SELECT`"]
    "`RENAME TABLE`": ["`SELECT`"]
    "`DROP TABLE`": ["`SELECT`", "`CREATE SCHEMA`"]
    "`USE`": ["`CREATE SCHEMA`"]
    "`CREATE USER`": ["`CREATE USER`"]
    "`GRANT`": ["`GRANT`"]
    "`ANALYZE TABLE`": ["`SELECT`"]
```
