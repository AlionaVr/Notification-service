package org.example.notificationservice.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.example.notificationservice.dto.SendCodeRequest;
import org.example.notificationservice.service.NotificationService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(NotificationController.class)
class NotificationControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @MockitoBean
    private NotificationService notificationService;

    @Test
    void whenSendCode_ValidRequest_returns200andCallsService() throws Exception {
        SendCodeRequest req = new SendCodeRequest();
        req.setEmail("user@example.com");
        req.setCode("123456");

        mockMvc.perform(post("/notifications/send-code")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(req)))
                .andExpect(status().isOk());

        verify(notificationService).sendVerificationCode("user@example.com", "123456");
    }
    @Test
    void whenSendCode_invalidEmail_returns400_andDoesNotCallService() throws Exception {
        SendCodeRequest req = new SendCodeRequest();
        req.setEmail("bad-email");
        req.setCode("123456");

        mockMvc.perform(post("/notifications/send-code")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(req)))
                .andExpect(status().isBadRequest());

        verify(notificationService, never()).sendVerificationCode(anyString(), anyString());
    }
    @Test
    void whenSendCode_blankCode_returns400_andDoesNotCallService() throws Exception {
        SendCodeRequest req = new SendCodeRequest();
        req.setEmail("user@example.com");
        req.setCode("");

        mockMvc.perform(post("/notifications/send-code")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(req)))
                .andExpect(status().isBadRequest());

        verify(notificationService, never()).sendVerificationCode(anyString(), anyString());
    }
}