package com.moonsail.sync.config;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.annotation.Autowired;
import java.util.ArrayList;
import java.util.List;

/**
 * @program: data-sync-ship
 * @description: TMQ多数据源配置类
 * 支持两种配置方式：
 * 1. 通过 application.yml 配置（传统方式）
 * 2. 通过环境变量 TMQ_SOURCES 配置 JSON 格式（推荐，优先级更高）
 * @author: 席璐伟
 * @create: 2025-12-12 17:05
 **/
@ConfigurationProperties(prefix = "spring.tdengine.tmq")
@Component
@Data
@Slf4j
public class TmqProperties {

    @Autowired
    private Environment environment;

    // 多数据源配置列表
    private List<TmqSource> sources = new ArrayList<>();

    // 全局消费线程配置
    private int processorNum = 2;
    private int ratePerProcessor = 1000;
    private int pollSleep = 100;

    // TMQ基础配置
    private boolean enableAutoCommit = true;
    private boolean msgWithTableName = true;
    private int autoCommitInterval = 1000;

    /**
     * Bean 初始化后执行
     * 优先从环境变量 TMQ_SOURCES 加载配置，如果存在则覆盖 application.yml 的配置
     */
    @PostConstruct
    public void init() {
        loadSourcesFromEnvironment();
    }

    /**
     * 从环境变量加载数据源配置
     */
    private void loadSourcesFromEnvironment() {
        String sourcesJson = environment.getProperty("TMQ_SOURCES");

        if (StringUtils.hasText(sourcesJson)) {
            try {
                log.info("========== 检测到环境变量 TMQ_SOURCES，开始解析 ==========");

                ObjectMapper mapper = new ObjectMapper();
                List<TmqSource> envSources = mapper.readValue(
                        sourcesJson,
                        new TypeReference<List<TmqSource>>() {}
                );

                if (envSources != null && !envSources.isEmpty()) {
                    // 覆盖 application.yml 中的配置
                    this.sources = envSources;

                    log.info("成功从环境变量加载 {} 个数据源配置（已覆盖 application.yml 配置）", envSources.size());

                    // 打印每个数据源的详细信息
                    for (int i = 0; i < envSources.size(); i++) {
                        TmqSource source = envSources.get(i);
                        log.info("  [数据源 {}] name={}, host={}:{}, type={}, topics={}, groupId={}",
                                i + 1,
                                source.getName(),
                                source.getHost(),
                                source.getPort(),
                                source.getType(),
                                source.getTopics(),
                                source.getGroupId()
                        );
                    }
                } else {
                    log.warn("⚠环境变量 TMQ_SOURCES 解析结果为空，将使用 application.yml 配置");
                }

            } catch (Exception e) {
                log.error("解析环境变量 TMQ_SOURCES 失败，将使用 application.yml 中的配置", e);
                log.error("环境变量内容: {}", sourcesJson);
                log.error("错误信息: {}", e.getMessage());
            }
        } else {
            if (sources.isEmpty()) {
                log.warn("未配置任何 TMQ 数据源（既没有环境变量 TMQ_SOURCES，application.yml 中也为空）");
            } else {
                log.info("使用 application.yml 中的配置，共 {} 个数据源", sources.size());
            }
        }

        log.info("========== TMQ 配置加载完成 ==========");
    }

    /**
     * 单个TMQ数据源配置
     */
    @Data
    public static class TmqSource {
        // 连接信息
        private String host;
        private String port;
        private String username;
        private String password;
        private String type; // ws 或 jni

        // Topic列表
        private List<String> topics = new ArrayList<>();

        // 消费组ID
        private String groupId;

        // 数据源名称（可选，用于日志标识）
        private String name;
    }
}