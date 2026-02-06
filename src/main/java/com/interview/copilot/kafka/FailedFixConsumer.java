package com.interview.copilot.kafka;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
@Slf4j
public class FailedFixConsumer {

    /**
     * 复现逻辑：
     * 虽然 yml 配置了 AckMode: BATCH 和 auto-commit: true
     * 但是！只要方法签名里有 Acknowledgment 参数，
     * Spring 就会认为："开发者想要自己控制 ack"。
     *
     * 如果你这里不调用 ack.acknowledge()，Spring 就会一直等，
     * 哪怕 batch 执行完了，它也不会替你提交。
     */
    @KafkaListener(topics = "bug-topic", groupId = "failed-fix-group", containerFactory = "kafkaListenerContainerFactory")
    public void listen(List<ConsumerRecord<String, String>> records) {
        log.info("Batch 收到 {} 条消息", records.size());

        for (ConsumerRecord<String, String> record : records) {
            log.info("处理消息: offset={}, value={}", record.offset(), record.value());

            // 模拟业务逻辑处理
            if (record.value().contains("error")) {
                log.error("遇到坏消息，抛出异常！");
                throw new RuntimeException("业务处理失败");
            }
        }

        log.info("本批次处理成功，Spring 准备提交 Offset");
    }
}
