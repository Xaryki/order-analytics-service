package com.eventprojection.deserializer;

import com.eventprojection.event.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.time.Instant;

public class JacksonEventDeserializer implements EventDeserializer {

    private static final Logger log = LoggerFactory.getLogger(JacksonEventDeserializer.class);

    private final ObjectMapper mapper;

    public JacksonEventDeserializer() {
        this.mapper = new ObjectMapper();
        this.mapper.registerModule(new JavaTimeModule());
    }

    @Override
    public DomainEvent deserialize(String json) {
        try {
            JsonNode root = mapper.readTree(json);

            String type = getRequiredText(root, "type");
            String orderId = getRequiredText(root, "orderId");
            Instant timestamp = Instant.parse(getRequiredText(root, "timestamp"));

            return switch (type) {
                case "OrderCreated" -> new OrderCreated(
                        orderId,
                        getRequiredText(root, "userId"),
                        timestamp
                );
                case "ItemAdded" -> new ItemAdded(
                        orderId,
                        getRequiredText(root, "itemName"),
                        new BigDecimal(getRequiredText(root, "price")),
                        getRequiredInt(root, "quantity"),
                        timestamp
                );
                case "StatusChanged" -> new StatusChanged(
                        orderId,
                        getRequiredText(root, "newStatus"),
                        timestamp
                );
                case "OrderCancelled" -> new OrderCancelled(
                        orderId,
                        getRequiredText(root, "reason"),
                        timestamp
                );
                default -> throw new EventDeserializationException("Unknown event type: " + type);
            };
        } catch (EventDeserializationException e) {
            throw e;
        } catch (Exception e) {
            throw new EventDeserializationException("Failed to deserialize event: " + e.getMessage(), e);
        }
    }

    private String getRequiredText(JsonNode root, String field) {
        JsonNode node = root.get(field);
        if (node == null || node.isNull()) {
            throw new EventDeserializationException("Missing required field: " + field);
        }
        return node.asText();
    }

    private int getRequiredInt(JsonNode root, String field) {
        JsonNode node = root.get(field);
        if (node == null || node.isNull()) {
            throw new EventDeserializationException("Missing required field: " + field);
        }
        if (!node.isNumber()) {
            throw new EventDeserializationException("Field '" + field + "' must be a number");
        }
        return node.asInt();
    }
}
