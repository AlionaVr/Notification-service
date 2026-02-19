package org.example.notificationservice.service.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.example.notificationservice.service.NotificationService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Component
@RequiredArgsConstructor
@Slf4j
public class VerificationCodeConsumer {

    private final KafkaConsumer<String, String> consumer;
    private final ObjectMapper objectMapper;
    private final NotificationService notificationService;
    private final ExecutorService executor = Executors.newSingleThreadExecutor();
    @Value("${kafka.topics.verification-codes}")
    private String topic;
    private volatile boolean running = true;

    @PostConstruct
    public void start() {
        consumer.subscribe(List.of(topic));
        executor.submit(this::pollLoop);
        log.info("Kafka consumer started. topic={}", topic);
    }

    private void pollLoop() {
        try {
            while (running) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                for (ConsumerRecord<String, String> r : records) {
                    try {
                        CodeMessage msg = objectMapper.readValue(r.value(), CodeMessage.class);
                        notificationService.sendVerificationCode(msg.email(), msg.code());
                    } catch (Exception e) {
                        log.error("Failed to handle record. topic={}, partition={}, offset={}",
                                r.topic(), r.partition(), r.offset(), e);
                    }
                }
            }
        } catch (WakeupException we) {
            log.info("Kafka consumer wakeup.");
        } catch (Exception e) {
            log.error("Kafka poll loop crashed", e);
        } finally {
            try {
                consumer.close();
            } catch (Exception ignored) {
                log.info("Kafka consumer closed.");
            }
            log.info("Kafka consumer stopped.");
        }
    }

    @PreDestroy
    public void stop() {
        running = false;
        consumer.wakeup();
        executor.shutdown();
    }

    public record CodeMessage(String email, String code) {
    }
}