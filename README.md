# data-sync-ship



## 数据回传服务


## TMQ Docker Compose 配置示例

```yaml
version: '3.8'

services:
  data-sync-ship:
    build:
      context: .
      dockerfile: Dockerfile
    container_name: data-sync-ship
    ports:
      - "8091:8091"
    environment:
      # TMQ 多数据源配置（JSON 格式）
      TMQ_SOURCES: >
        [
          {
            "name": "source-a",
            "host": "192.168.0.125",
            "port": "6041",
            "username": "root",
            "password": "taosdata",
            "type": "ws",
            "topics": ["iot_data"],
            "groupId": "gId_source1"
          },
          {
            "name": "source-b",
            "host": "192.168.0.125",
            "port": "6041",
            "username": "root",
            "password": "taosdata",
            "type": "ws",
            "topics": ["much_test"],
            "groupId": "gId_source2"
          }
        ]

