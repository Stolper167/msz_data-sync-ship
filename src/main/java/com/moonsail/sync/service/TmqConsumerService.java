package com.moonsail.sync.service;

import cn.hutool.json.JSONObject;
import com.google.common.util.concurrent.RateLimiter;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import com.moonsail.sync.config.TmqProperties;
import com.taosdata.jdbc.tmq.ConsumerRecord;
import com.taosdata.jdbc.tmq.ConsumerRecords;
import com.taosdata.jdbc.tmq.TMQConstants;
import com.taosdata.jdbc.tmq.TaosConsumer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import java.sql.SQLException;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.*;

/**
 * @program: data-sync-ship
 * @description: TDengine TMQ核心消费服务 - 使用自定义线程池优化
 * @author: 席璐伟
 * @create: 2025-12-15 10:46
 **/
@Slf4j
@Service
public class TmqConsumerService implements SmartLifecycle {

    // 序列化器
    private static final String DESERIALIZER_CLASS = "com.moonsail.sync.deserializer.TmqDataDeserializer";

    @Autowired
    private TmqProperties tmqProperties;

    // 存储所有TaosConsumer实例
    private final List<TaosConsumer<JSONObject>> consumerInstances = new CopyOnWriteArrayList<>();

    // ========== 线程池 ==========
    // 主消费线程池：用于运行每个topic的消费循环
    private ExecutorService consumerExecutor;
    // 消息处理线程池：用于并发处理消费到的消息（所有topic共享）
    private ExecutorService messageProcessExecutor;

    private volatile boolean isRunning = false;

    @Override
    public void start() {
        log.info("========== 开始启动TMQ消费服务 ==========");

        if (tmqProperties.getSources().isEmpty()) {
            log.warn("未配置任何TMQ数据源，消费服务未启动");
            return;
        }

        // 初始化线程池
        initThreadPools();

        //在提交任务前设置为 true(防止第一个消费者启动失败)
        isRunning = true;

        int totalConsumers = 0;

        // 遍历每个数据源
        for (TmqProperties.TmqSource source : tmqProperties.getSources()) {
            // 数据源名称
            String sourceName = StringUtils.hasText(source.getName())
                    ? source.getName()
                    : String.format("%s:%s", source.getHost(), source.getPort());

            log.info("正在启动数据源[{}]的消费者，Topic数量: {}", sourceName, source.getTopics().size());

            // 为当前数据源构建配置
            Properties prop = buildProperties(source);

            // 遍历该数据源下的每个Topic
            for (String topic : source.getTopics()) {
                try {
                    // 创建消费者
                    TaosConsumer<JSONObject> consumer = new TaosConsumer<>(prop);
                    consumer.subscribe(Collections.singletonList(topic));
                    consumerInstances.add(consumer);

                    // 初始化消费参数
                    Semaphore semaphore = new Semaphore(tmqProperties.getProcessorNum());
                    int sleepTime = tmqProperties.getPollSleep();
                    int rate = tmqProperties.getRatePerProcessor();

                    // 使用线程池提交消费任务
                    consumerExecutor.submit(() ->
                            consumerRun(sourceName, topic, consumer, semaphore, sleepTime, rate)
                    );

                    totalConsumers++;
                    log.info("数据源[{}] Topic[{}] 消费者启动成功", sourceName, topic);

                } catch (SQLException e) {
                    log.error("数据源[{}] Topic[{}] 消费者初始化失败", sourceName, topic, e);
                }
            }
        }

        isRunning = true;
        log.info("========== TMQ消费服务启动完成，共启动{}个数据源，{}个消费者 ==========",
                tmqProperties.getSources().size(), totalConsumers);
    }

    /**
     * 初始化线程池
     */
    private void initThreadPools() {
        // 计算总的topic数量
        int totalTopics = tmqProperties.getSources().stream()
                .mapToInt(source -> source.getTopics().size())
                .sum();

        // 1. 主消费线程池：固定大小，每个topic一个线程
        ThreadFactory consumerThreadFactory = new ThreadFactoryBuilder()
                .setNameFormat("TMQ-Consumer-%d")
                .setDaemon(false)
                .build();

        consumerExecutor = new ThreadPoolExecutor(
                totalTopics,                    // 核心线程数 = topic数量
                totalTopics,                    // 最大线程数 = topic数量
                0L,                             // 空闲线程存活时间
                TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(10),  // 队列容量
                consumerThreadFactory,
                new ThreadPoolExecutor.CallerRunsPolicy() // 拒绝策略
        );

        log.info("主消费线程池初始化完成，线程数: {}", totalTopics);

        // 2. 消息处理线程池：所有topic共享
        int processorThreads = tmqProperties.getProcessorNum() * 2; // 可根据实际情况调整

        ThreadFactory processorThreadFactory = new ThreadFactoryBuilder()
                .setNameFormat("TMQ-Processor-%d")
                .setDaemon(false)
                .build();

        messageProcessExecutor = new ThreadPoolExecutor(
                processorThreads,               // 核心线程数
                processorThreads * 2,           // 最大线程数
                60L,                            // 空闲线程存活时间
                TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(1000), // 队列容量
                processorThreadFactory,
                new ThreadPoolExecutor.CallerRunsPolicy()
        );

        log.info("消息处理线程池初始化完成，核心线程数: {}, 最大线程数: {}",
                processorThreads, processorThreads * 2);
    }

    /**
     * 单个Topic的核心消费逻辑
     */
    private void consumerRun(String sourceName, String topic, TaosConsumer<JSONObject> consumer,
                             Semaphore semaphore, int sleepTime, int rate) {
        String threadName = String.format("[数据源:%s][Topic:%s]", sourceName, topic);
        log.info("{} 消费线程启动", threadName);

        try {
            while (!Thread.interrupted() && isRunning) {
                try {
                    if (semaphore.tryAcquire()) {
                        ConsumerRecords<JSONObject> records = consumer.poll(Duration.ofMillis(sleepTime));

                        // 使用共享的消息处理线程池
                        messageProcessExecutor.submit(() -> {
                            RateLimiter limiter = RateLimiter.create(rate);
                            try {
                                for (ConsumerRecord<JSONObject> record : records) {
                                    limiter.acquire();
                                    log.info("{} [{}] Thread:{} -> 消费到消息：{}",
                                            threadName, LocalDateTime.now(),
                                            Thread.currentThread().getName(),
                                            record.value());
                                }
                            } catch (Exception e) {
                                log.error("{} 处理消息异常", threadName, e);
                            } finally {
                                semaphore.release();
                            }
                        });
                    }
                } catch (SQLException e) {
                    // 检查是否是应用关闭导致的
                    if (!isRunning || Thread.interrupted()) {
                        log.info("{} 应用正在关闭，消费线程正常退出", threadName);
                        break;
                    }

                    // 运行时的真实错误
                    log.error("{} 拉取消息异常", threadName, e);

                    // 等待后重试
                    try {
                        Thread.sleep(1000);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        log.info("{} 消费线程被中断", threadName);
                        break;
                    }
                }
            }
        } finally {
            log.info("{} 消费线程已完全退出", threadName);
        }
    }

    @Override
    public void stop() {
        log.info("========== 开始停止所有Topic消费者 ==========");
        isRunning = false;

        // 等待一小段时间，让消费循环自然退出
        try {
            Thread.sleep(200);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        // 1. 关闭主消费线程池
        shutdownExecutor(consumerExecutor, "主消费线程池", 10);

        // 2. 关闭消息处理线程池
        shutdownExecutor(messageProcessExecutor, "消息处理线程池", 10);

        // 3. 关闭所有消费者实例
        for (TaosConsumer<JSONObject> consumer : consumerInstances) {
            try {
                consumer.close();
                log.info("消费者实例关闭成功");
            } catch (SQLException e) {
                log.debug("消费者实例关闭时出现异常（可忽略）: {}", e.getMessage());
            }
        }

        // 4. 清空缓存
        consumerInstances.clear();

        log.info("========== 所有Topic消费者已停止 ==========");
    }

    /**
     * 优雅关闭线程池
     */
    private void shutdownExecutor(ExecutorService executor, String name, int timeoutSeconds) {
        if (executor == null || executor.isShutdown()) {
            return;
        }

        log.info("正在关闭{}...", name);

        // 1. 停止接收新任务
        executor.shutdown();

        try {
            // 2. 等待现有任务完成
            if (!executor.awaitTermination(timeoutSeconds, TimeUnit.SECONDS)) {
                log.warn("{} 未能在{}秒内完成，强制关闭", name, timeoutSeconds);

                // 3. 强制关闭
                List<Runnable> droppedTasks = executor.shutdownNow();
                log.warn("{} 强制关闭，丢弃了{}个未执行的任务", name, droppedTasks.size());

                // 4. 再次等待
                if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                    log.error("{} 强制关闭后仍未完全停止", name);
                }
            } else {
                log.info("{} 已正常关闭", name);
            }
        } catch (InterruptedException e) {
            log.error("{} 关闭时被中断", name, e);
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    /**
     * 为指定数据源构建TMQ配置
     */
    private Properties buildProperties(TmqProperties.TmqSource source) {
        Properties prop = new Properties();

        // 连接配置
        prop.setProperty(TMQConstants.CONNECT_TYPE, source.getType());
        prop.setProperty(TMQConstants.BOOTSTRAP_SERVERS, source.getHost() + ":" + source.getPort());
        prop.setProperty(TMQConstants.CONNECT_USER, source.getUsername());
        prop.setProperty(TMQConstants.CONNECT_PASS, source.getPassword());
        prop.setProperty(TMQConstants.GROUP_ID, source.getGroupId());

        // 全局配置
        prop.setProperty(TMQConstants.MSG_WITH_TABLE_NAME, String.valueOf(tmqProperties.isMsgWithTableName()));
        prop.setProperty(TMQConstants.ENABLE_AUTO_COMMIT, String.valueOf(tmqProperties.isEnableAutoCommit()));
        prop.setProperty(TMQConstants.AUTO_COMMIT_INTERVAL, String.valueOf(tmqProperties.getAutoCommitInterval()));
        prop.setProperty(TMQConstants.VALUE_DESERIALIZER_ENCODING, "UTF-8");
        prop.setProperty(TMQConstants.VALUE_DESERIALIZER, DESERIALIZER_CLASS);

        return prop;
    }

    @Override
    public boolean isRunning() {
        return isRunning;
    }

    @Override
    public int getPhase() {
        return 0;
    }

    @Override
    public boolean isAutoStartup() {
        return true;
    }

    @Override
    public void stop(Runnable callback) {
        stop();
        callback.run();
    }
}