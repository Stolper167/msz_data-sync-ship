package com.moonsail.sync.deserializer;

import cn.hutool.json.JSONObject;
import com.taosdata.jdbc.tmq.Deserializer;
import com.taosdata.jdbc.tmq.DeserializerException;
import lombok.extern.slf4j.Slf4j;

import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Map;

/**
 * @program: data-sync-ship
 * @description: TMQ消息反序列化器：将ResultSet转为JSONObject
 * @author: 席璐伟
 * @create: 2025-12-12 16:35
 **/
@Slf4j
public class TmqDataDeserializer implements Deserializer<JSONObject> {


    @Override
    public void configure(Map<?, ?> configs) {
        Deserializer.super.configure(configs);
    }

    @Override
    public JSONObject deserialize(ResultSet resultSet, String s, String s1) throws DeserializerException {
        JSONObject jsonObject = new JSONObject();
        try {
            ResultSetMetaData metaData = resultSet.getMetaData();
            int columnCount = metaData.getColumnCount();

            for (int i = 1; i <= columnCount; i++) {
                String columnName = metaData.getColumnName(i); // 字段名
                int columnType = metaData.getColumnType(i);    // 字段类型
                String columnTypeName = metaData.getColumnTypeName(i); // TDengine类型名
                Object value = resultSet.getObject(i);         // 原始值

                // ========== 核心修复：类型转换 ==========
                if (value == null) {
                    jsonObject.put(columnName, null);
                    continue;
                }

                // 1. TIMESTAMP类型：时间戳（毫秒）→ 可读时间字符串
                if (columnType == Types.TIMESTAMP || "TIMESTAMP".equalsIgnoreCase(columnTypeName)) {
                    if (value instanceof Long) {
                        // 转换为东八区可读时间
                        LocalDateTime dateTime = LocalDateTime.ofInstant(
                                Instant.ofEpochMilli((Long) value),
                                ZoneId.of("Asia/Shanghai")
                        );
                        jsonObject.put(columnName, dateTime.toString());
                        // 可选：同时保留原始时间戳
                        // jsonObject.put(columnName + "_timestamp", value);
                    } else {
                        jsonObject.put(columnName, value.toString());
                    }
                }
                // 2. VARCHAR/NCHAR/TEXT类型：byte[] → UTF-8字符串
                else if (
                    // SQL标准类型：VARCHAR/NCHAR/TEXT(CLOB)
                        columnType == Types.VARCHAR || columnType == Types.NCHAR || columnType == Types.CLOB
                                // TDengine自定义类型名：兼容VARCHAR/NCHAR/TEXT
                                || "VARCHAR".equalsIgnoreCase(columnTypeName)
                                || "NCHAR".equalsIgnoreCase(columnTypeName)
                                || "TEXT".equalsIgnoreCase(columnTypeName)
                ) {
                    if (value instanceof byte[]) {
                        String strValue = new String((byte[]) value, StandardCharsets.UTF_8);
                        jsonObject.put(columnName, strValue);
                    } else {
                        jsonObject.put(columnName, value.toString());
                    }
                }
                // 3. 其他类型：直接保留原值
                else {
                    jsonObject.put(columnName, value);
                }
            }
        } catch (SQLException e) {
            log.error("反序列化TMQ消息失败", e);
            throw new DeserializerException("反序列化失败", e);
        }
        return jsonObject;
    }

    @Override
    public void close() {
        Deserializer.super.close();
    }
}
