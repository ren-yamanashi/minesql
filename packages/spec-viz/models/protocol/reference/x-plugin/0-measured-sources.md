---
from:
  - 001_protocol/reference/x_plugin_behavior.md#capability の実測値
---

| 記述                                          | MySQL のソース                                                                                      |
| --------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| 8.4 のソースでも capability の構成は同じ 8 個 | client.cc の capabilities_configurator (`plugin/x/src/client.cc:199-221`)                           |
| `session_connect_attrs` は設定専用 (取得不可) | handler_connection_attributes.h (`plugin/x/src/capabilities/handler_connection_attributes.h:37-39`) |
