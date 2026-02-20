package org.example.notificationservice.dto.event;

public record SendCodeEvent(String email, String code) {
}