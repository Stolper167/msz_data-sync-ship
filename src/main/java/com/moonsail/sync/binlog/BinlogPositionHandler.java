package com.moonsail.sync.binlog;

import lombok.Data;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class BinlogPositionHandler {

    private final StringRedisTemplate redisTemplate;

    private static final String BINLOG_POS_KEY = "sync:binlog:position";

    public BinlogPosition getPosition() {
        String filename = redisTemplate.opsForHash().get(BINLOG_POS_KEY, "filename") == null ? null :
                (String) redisTemplate.opsForHash().get(BINLOG_POS_KEY, "filename");
        String positionStr = redisTemplate.opsForHash().get(BINLOG_POS_KEY, "position") == null ? null :
                (String) redisTemplate.opsForHash().get(BINLOG_POS_KEY, "position");

        if (filename != null && positionStr != null) {
            long position = Long.parseLong(positionStr);
            log.info("从Redis加载Binlog位置: file={}, pos={}", filename, position);
            return new BinlogPosition(filename, position);
        }
        return null;
    }

    public void savePosition(String filename, long position) {
        redisTemplate.opsForHash().put(BINLOG_POS_KEY, "filename", filename);
        redisTemplate.opsForHash().put(BINLOG_POS_KEY, "position", String.valueOf(position));
    }

    @Data
    public static class BinlogPosition {
        private final String filename;
        private final long position;
    }
}