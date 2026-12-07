---
from:
  - 001_protocol/reference/x_plugin_behavior.md#capability の実測値
---

| 名前                        | `Any` の `type`       | 値                                                                           | MineSQL  |
| --------------------------- | --------------------- | ---------------------------------------------------------------------------- | -------- |
| `tls`                       | `SCALAR` (`V_BOOL`)   | `false`                                                                      | 同じ値   |
| `authentication.mechanisms` | `ARRAY`               | `"MYSQL41"`、`"SHA256_MEMORY"`                                               | 同じ値   |
| `doc.formats`               | `SCALAR` (`V_STRING`) | `"text"`                                                                     | 同じ値   |
| `client.interactive`        | `SCALAR` (`V_BOOL`)   | `false`                                                                      | 同じ値   |
| `compression`               | `OBJECT`              | `algorithm`: `"deflate_stream"`、`"lz4_message"`、`"zstd_stream"` の `ARRAY` | 返さない |
| `node_type`                 | `SCALAR` (`V_STRING`) | `"mysql"`                                                                    | 同じ値   |
| `client.pwd_expire_ok`      | `SCALAR` (`V_BOOL`)   | `false`                                                                      | 同じ値   |
