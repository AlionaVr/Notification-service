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
import org.example.notificationservice.dto.event.SendCodeEvent;
import org.example.notificationservice.service.NotificationService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

@Component
@RequiredArgsConstructor
@Slf4j
public class VerificationCodeConsumer {

    private final KafkaConsumer<String, String> consumer;
    private final ObjectMapper objectMapper;
    private final NotificationService notificationService;

    @Value("${kafka.topics.verification-codes}")
    private String topic;

    private final ExecutorService executor = Executors.newSingleThreadExecutor(r -> {
        Thread thread = new Thread(r, "kafka-consumer-thread");
        thread.setDaemon(true);
        return thread;
    });

    @PostConstruct
    public void start() {
        consumer.subscribe(List.of(topic));
        executor.submit(this::pollLoop);
        log.info("Kafka consumer started. topic={}", topic);
    }

    private void pollLoop() {
        try {
            while (!Thread.currentThread().isInterrupted()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                for (ConsumerRecord<String, String> record : records) {
                    processRecord(record);
                }
            }
        } catch (WakeupException we) {
            log.info("Kafka consumer received wakeup signal, shutting down");
        } catch (Exception e) {
            log.error("Kafka poll loop crashed", e);
        } finally {
            log.info("Kafka consumer stopped.");
        }
    }

    private void processRecord(ConsumerRecord<String, String> record) {
        try {
            SendCodeEvent event = objectMapper.readValue(record.value(), SendCodeEvent.class);
            notificationService.sendVerificationCode(event.email(), event.code());
        } catch (Exception e) {
            log.error(
                    "Failed to process record: topic={}, partition={}, offset={}",
                    record.topic(), record.partition(), record.offset(), e
            );
        }
    }

    @PreDestroy
    public void stop() {
        log.info("Stopping Kafka consumer...");
        consumer.wakeup();
        executor.shutdown();
        try {
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                log.warn("Executor did not terminate in time, forcing shutdown");
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            executor.shutdownNow();
        }
        log.info("Kafka consumer stopped");
    }
}