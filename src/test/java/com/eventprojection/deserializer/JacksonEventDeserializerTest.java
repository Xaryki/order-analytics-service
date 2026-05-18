package com.eventprojection.deserializer;

import com.eventprojection.event.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;

import static org.assertj.core.api.Assertions.*;

class JacksonEventDeserializerTest {

    private JacksonEventDeserializer deserializer;

    @BeforeEach
    void setUp() {
        deserializer = new JacksonEventDeserializer();
    }

    @Test
    void shouldDeserializeOrderCreated() {
        String json = """
                {
                    "type": "OrderCreated",
                    "orderId": "ORD-001",
                    "userId": "USER-1",
                    "timestamp": "2024-01-15T10:30:00Z"
                }
                """;

        DomainEvent event = deserializer.deserialize(json);

        assertThat(event).isInstanceOf(OrderCreated.class);
        OrderCreated created = (OrderCreated) event;
        assertThat(created.orderId()).isEqualTo("ORD-001");
        assertThat(created.userId()).isEqualTo("USER-1");
        assertThat(created.timestamp()).isEqualTo(Instant.parse("2024-01-15T10:30:00Z"));
    }

    @Test
    void shouldDeserializeItemAdded() {
        String json = """
                {
                    "type": "ItemAdded",
                    "orderId": "ORD-001",
                    "itemName": "Laptop",
                    "price": "999.99",
                    "quantity": 2,
                    "timestamp": "2024-01-15T10:31:00Z"
                }
                """;

        DomainEvent event = deserializer.deserialize(json);

        assertThat(event).isInstanceOf(ItemAdded.class);
        ItemAdded item = (ItemAdded) event;
        assertThat(item.orderId()).isEqualTo("ORD-001");
        assertThat(item.itemName()).isEqualTo("Laptop");
        assertThat(item.price()).isEqualByComparingTo(new BigDecimal("999.99"));
        assertThat(item.quantity()).isEqualTo(2);
        assertThat(item.timestamp()).isEqualTo(Instant.parse("2024-01-15T10:31:00Z"));
    }

    @Test
    void shouldDeserializeStatusChanged() {
        String json = """
                {
                    "type": "StatusChanged",
                    "orderId": "ORD-001",
                    "newStatus": "paid",
                    "timestamp": "2024-01-15T11:00:00Z"
                }
                """;

        DomainEvent event = deserializer.deserialize(json);

        assertThat(event).isInstanceOf(StatusChanged.class);
        StatusChanged status = (StatusChanged) event;
        assertThat(status.orderId()).isEqualTo("ORD-001");
        assertThat(status.newStatus()).isEqualTo("paid");
        assertThat(status.timestamp()).isEqualTo(Instant.parse("2024-01-15T11:00:00Z"));
    }

    @Test
    void shouldDeserializeOrderCancelled() {
        String json = """
                {
                    "type": "OrderCancelled",
                    "orderId": "ORD-002",
                    "reason": "Customer changed mind",
                    "timestamp": "2024-01-15T12:00:00Z"
                }
                """;

        DomainEvent event = deserializer.deserialize(json);

        assertThat(event).isInstanceOf(OrderCancelled.class);
        OrderCancelled cancelled = (OrderCancelled) event;
        assertThat(cancelled.orderId()).isEqualTo("ORD-002");
        assertThat(cancelled.reason()).isEqualTo("Customer changed mind");
        assertThat(cancelled.timestamp()).isEqualTo(Instant.parse("2024-01-15T12:00:00Z"));
    }

    @Test
    void shouldThrowOnInvalidJson() {
        assertThatThrownBy(() -> deserializer.deserialize("not a json"))
                .isInstanceOf(EventDeserializationException.class)
                .hasMessageContaining("Failed to deserialize event");
    }

    @Test
    void shouldThrowOnMissingType() {
        String json = """
                {
                    "orderId": "ORD-001",
                    "timestamp": "2024-01-15T10:30:00Z"
                }
                """;

        assertThatThrownBy(() -> deserializer.deserialize(json))
                .isInstanceOf(EventDeserializationException.class)
                .hasMessageContaining("Missing required field: type");
    }

    @Test
    void shouldThrowOnUnknownType() {
        String json = """
                {
                    "type": "UnknownEvent",
                    "orderId": "ORD-001",
                    "timestamp": "2024-01-15T10:30:00Z"
                }
                """;

        assertThatThrownBy(() -> deserializer.deserialize(json))
                .isInstanceOf(EventDeserializationException.class)
                .hasMessageContaining("Unknown event type: UnknownEvent");
    }

    @Test
    void shouldThrowOnMissingRequiredField() {
        String json = """
                {
                    "type": "OrderCreated",
                    "orderId": "ORD-001",
                    "timestamp": "2024-01-15T10:30:00Z"
                }
                """;

        assertThatThrownBy(() -> deserializer.deserialize(json))
                .isInstanceOf(EventDeserializationException.class)
                .hasMessageContaining("Missing required field: userId");
    }

    @Test
    void shouldThrowOnInvalidTimestamp() {
        String json = """
                {
                    "type": "OrderCreated",
                    "orderId": "ORD-001",
                    "userId": "USER-1",
                    "timestamp": "not-a-timestamp"
                }
                """;

        assertThatThrownBy(() -> deserializer.deserialize(json))
                .isInstanceOf(EventDeserializationException.class)
                .hasMessageContaining("Failed to deserialize event");
    }

    @Test
    void shouldThrowOnEmptyJson() {
        assertThatThrownBy(() -> deserializer.deserialize(""))
                .isInstanceOf(EventDeserializationException.class);
    }

    @Test
    void shouldThrowOnNullFieldValue() {
        String json = """
                {
                    "type": "OrderCreated",
                    "orderId": null,
                    "userId": "USER-1",
                    "timestamp": "2024-01-15T10:30:00Z"
                }
                """;

        assertThatThrownBy(() -> deserializer.deserialize(json))
                .isInstanceOf(EventDeserializationException.class)
                .hasMessageContaining("Missing required field: orderId");
    }
}
