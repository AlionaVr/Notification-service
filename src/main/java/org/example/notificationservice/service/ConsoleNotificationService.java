package org.example.notificationservice.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class ConsoleNotificationService implements NotificationService{

    @Override
    public void sendVerificationCode(String email, String code) {
        log.info("Sending notification to email: {}", email);
        System.out.println("----you have new message----");
        System.out.printf("Hello! Your verification code is: %s%n", code);
        System.out.println("Code active for 10 minutes");
    }
}
