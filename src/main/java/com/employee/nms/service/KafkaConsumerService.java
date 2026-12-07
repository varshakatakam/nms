package com.employee.nms.service;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Service
public class KafkaConsumerService {

    private final EmailService emailService;
    private final ObjectMapper objectMapper;

    public KafkaConsumerService(EmailService emailService,
                                ObjectMapper objectMapper) {
        this.emailService = emailService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(
            topics = "employee-events",
            groupId = "notification-group"
    )
    public void consumeEvent(String message) {

        System.out.println("Received Kafka Event: " + message);

        try {
            JsonNode event = objectMapper.readTree(message);

            String eventType = event.get("eventType").asText();
            String name = event.get("name").asText();
            String email = event.get("email").asText();

            if ("EMPLOYEE_CREATED".equals(eventType)) {

                emailService.sendEmail(
                        email,
                        "Employee Registration Successful",
                        "Dear " + name + ",\n\n"
                                + "Your employee record has been created successfully."
                                + "\n\nRegards,\nHR Team"
                );

            } else if ("EMPLOYEE_UPDATED".equals(eventType)) {

                emailService.sendEmail(
                        email,
                        "Employee Details Updated",
                        "Dear " + name + ",\n\n"
                                + "Your employee details have been updated successfully."
                                + "\n\nRegards,\nHR Team"
                );
            }

        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to process employee notification", e);
        }
    }
}