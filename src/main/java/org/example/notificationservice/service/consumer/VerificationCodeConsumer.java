package org.example.notificationservice.service.consumer;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.notificationservice.dto.event.SendCodeEvent;
import org.example.notificationservice.service.NotificationService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class VerificationCodeConsumer {

    private final NotificationService notificationService;

    @KafkaListener(
            topics = "${topics.verification-codes}",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    private void listen(
            @Payload SendCodeEvent event,
            Acknowledgment ack,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset
    ) {
        log.info("Received message: topic={}, partition={}, offset={}", topic, partition, offset);
        try {
            notificationService.sendVerificationCode(event.email(), event.code());
            ack.acknowledge();
        } catch (Exception e) {
            log.error("Failed to handle event. topic={}, partition={}, offset={}, email={}",
                    topic, partition, offset, event.email(), e);
        }
    }
}