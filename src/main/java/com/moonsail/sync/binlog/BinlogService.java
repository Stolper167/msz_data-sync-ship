package com.moonsail.sync.binlog;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.event.*;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.Serializable;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Slf4j
@Service
public class BinlogService {

    @Value("${spring.datasource.dynamic.datasource.master.url}")
    private String dbUrl;
    @Value("${spring.datasource.dynamic.datasource.master.username}")
    private String dbUser;
    @Value("${spring.datasource.dynamic.datasource.master.password}")
    private String dbPassword;

    private final BinlogPositionHandler positionHandler;

    private final Map<Long, String> tableMap = new ConcurrentHashMap<>();

    public BinlogService(BinlogPositionHandler positionHandler) {
        this.positionHandler = positionHandler;
    }

    @PostConstruct
    public void start() {
        // 单独线程启动，避免阻塞主线程
        ExecutorService executor = Executors.newSingleThreadExecutor();
        executor.submit(this::runBinlogClient);
    }

    public void runBinlogClient() {
        // 解析 URL 获取 host 和 port
        String cleanUrl = dbUrl.substring(13);
        String host = cleanUrl.split(":")[0];
        int port = Integer.parseInt(cleanUrl.split(":")[1].split("/")[0]);

        BinaryLogClient client = new BinaryLogClient(host, port, dbUser, dbPassword);

        // 关键配置：让反序列化器兼容各种数据类型
        EventDeserializer eventDeserializer = new EventDeserializer();
        eventDeserializer.setCompatibilityMode(
                EventDeserializer.CompatibilityMode.DATE_AND_TIME_AS_LONG,
                EventDeserializer.CompatibilityMode.CHAR_AND_BINARY_AS_BYTE_ARRAY
        );
        client.setEventDeserializer(eventDeserializer);

        // 设置 ServerId，必须唯一
        client.setServerId(1001);

        // 注册事件监听器
        client.registerEventListener(event -> {
            EventData data = event.getData();
            EventHeaderV4 header = event.getHeader();

            // 1. 处理 TABLE_MAP 事件 (建立 ID 到 表名 的映射)
            // MySQL Binlog 中，RowData 之前通常紧跟 TableMapEvent
            if (data instanceof TableMapEventData) {
                TableMapEventData tableData = (TableMapEventData) data;
                tableMap.put(tableData.getTableId(), tableData.getDatabase() + "." + tableData.getTable());
            }

            // 2. 处理数据变更事件 (INSERT / UPDATE / DELETE)
            if (EventType.isRowMutation(header.getEventType())) {
                handleRowEvent(header, data);
                // 3. 处理完后保存位点 (同步保存，保证不丢数据)
                positionHandler.savePosition(client.getBinlogFilename(), client.getBinlogPosition());
            }
        });

        // 注册生命周期监听器
        client.registerLifecycleListener(new BinaryLogClient.LifecycleListener() {
            @Override
            public void onConnect(BinaryLogClient client) {
                log.info("Binlog Client 已连接");
            }

            @Override
            public void onCommunicationFailure(BinaryLogClient client, Exception ex) {
                log.error("Binlog 通信失败，准备重连...", ex);
            }

            @Override
            public void onEventDeserializationFailure(BinaryLogClient client, Exception ex) {
                log.error("Binlog 反序列化失败", ex);
            }

            @Override
            public void onDisconnect(BinaryLogClient client) {
                log.info("Binlog Client 已断开");
            }
        });

        // 循环重试逻辑
        while (true) {
            try {
                // 读取断点
                BinlogPositionHandler.BinlogPosition pos = positionHandler.getPosition();
                if (pos != null) {
                    client.setBinlogFilename(pos.getFilename());
                    client.setBinlogPosition(pos.getPosition());
                }

                client.connect(); // 阻塞方法
            } catch (IOException e) {
                log.error("Binlog 连接异常", e);
                try {
                    TimeUnit.SECONDS.sleep(5); // 失败后休眠5秒重试
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    private void handleRowEvent(EventHeaderV4 header, EventData data) {
        EventType type = header.getEventType();
        long tableId = -1;
        String operation = "";
        String sql = "";

        // 根据具体事件类型强转，获取 tableId 和 数据
        if (EventType.isWrite(type)) {
            WriteRowsEventData writeData = (WriteRowsEventData) data;
            tableId = writeData.getTableId();
            operation = "INSERT";
            sql = generateInsertSql(writeData.getRows());

        } else if (EventType.isUpdate(type)) {
            UpdateRowsEventData updateData = (UpdateRowsEventData) data;
            tableId = updateData.getTableId();
            operation = "UPDATE";
            sql = generateUpdateSql(updateData.getRows());

        } else if (EventType.isDelete(type)) {
            DeleteRowsEventData deleteData = (DeleteRowsEventData) data;
            tableId = deleteData.getTableId();
            operation = "DELETE";
            sql = generateDeleteSql(deleteData.getRows());
        }

        // 获取表名
        String dbTableName = tableMap.getOrDefault(tableId, "UnknownDB.UnknownTable");
        String dbName = dbTableName.contains(".") ? dbTableName.split("\\.")[0] : "Unknown";

        // 打印结果
        log.info("检测到变更 -> 数据库: [{}], 表: [{}], 类型: [{}], SQL(拟态): [{}]",
                dbName, dbTableName, operation, sql);
    }

    // --- SQL 生成逻辑 ---

    private String generateInsertSql(List<Serializable[]> rows) {
        StringBuilder sb = new StringBuilder();
        for (Serializable[] row : rows) {
            sb.append("INSERT INTO TABLE VALUES (")
                    .append(formatRow(row)) // 使用自定义格式化
                    .append("); ");
        }
        return sb.toString();
    }

    private String generateUpdateSql(List<Map.Entry<Serializable[], Serializable[]>> rows) {
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<Serializable[], Serializable[]> row : rows) {
            sb.append("UPDATE TABLE SET ")
                    .append(formatRow(row.getValue())) // 新值
                    .append(" WHERE OLD_VALS=")
                    .append(formatRow(row.getKey()))   // 旧值
                    .append("; ");
        }
        return sb.toString();
    }

    private String generateDeleteSql(List<Serializable[]> rows) {
        StringBuilder sb = new StringBuilder();
        for (Serializable[] row : rows) {
            sb.append("DELETE FROM TABLE WHERE VALS=")
                    .append(formatRow(row)) // 使用自定义格式化
                    .append("; ");
        }
        return sb.toString();
    }

    /**
     * 核心辅助方法：将行数据格式化为可读字符串
     * 重点解决 [B@xxxxx 乱码问题
     */
    private String formatRow(Serializable[] row) {
        if (row == null) {
            return "";
        }
        return Arrays.stream(row)
                .map(this::convertVal)
                .collect(Collectors.joining(", "));
    }

    private String convertVal(Serializable val) {
        if (val == null) {
            return "null";
        }
        // 如果是字节数组 (VARCHAR/TEXT)，转为 String
        if (val instanceof byte[]) {
            return "'" + new String((byte[]) val) + "'";
        }
        // 如果是空数组（有些空字符串会变为空字节数组）
        if (val instanceof byte[] && ((byte[]) val).length == 0) {
            return "''";
        }
        // 其他类型 (Long, Integer 等) 直接转 String
        return String.valueOf(val);
    }
}