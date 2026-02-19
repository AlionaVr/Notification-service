package org.example.notificationservice.service;

public interface NotificationService {
    void sendVerificationCode(String email, String code);
}
