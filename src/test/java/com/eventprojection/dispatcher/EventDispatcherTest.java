package com.eventprojection.dispatcher;

import com.eventprojection.deserializer.JacksonEventDeserializer;
import com.eventprojection.event.*;
import com.eventprojection.handler.HandleResult;
import com.eventprojection.handler.ProjectionHandler;
import com.eventprojection.offset.OffsetStore;
import com.eventprojection.transaction.TransactionManager;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class EventDispatcherTest {

    @Test
    void shouldRouteOrderCreatedToAllSupportingHandlers() throws Exception {
        String json = """
                {"type":"OrderCreated","orderId":"O1","userId":"U1","timestamp":"2024-01-01T00:00:00Z"}
                """;

        var result = dispatchAndCollect(json);

        assertThat(result.receivedEvents).hasSize(2);
        assertThat(result.receivedEvents).allSatisfy(e -> assertThat(e).isInstanceOf(OrderCreated.class));
        assertThat(result.offsetStore.lastSavedOffset).isEqualTo(1);
    }

    @Test
    void shouldRouteItemAddedOnlyToOrderHandler() throws Exception {
        String json = """
                {"type":"ItemAdded","orderId":"O1","itemName":"Laptop","price":"100","quantity":1,"timestamp":"2024-01-01T00:00:00Z"}
                """;

        var result = dispatchAndCollect(json);

        assertThat(result.receivedEvents).hasSize(1);
        assertThat(result.receivedEvents.getFirst()).isInstanceOf(ItemAdded.class);
        assertThat(result.handlerNames).containsExactly("order");
    }

    @Test
    void shouldRouteStatusChangedDeliveredToBothHandlers() throws Exception {
        String json = """
                {"type":"StatusChanged","orderId":"O1","newStatus":"delivered","timestamp":"2024-01-01T00:00:00Z"}
                """;

        var result = dispatchAndCollect(json);

        assertThat(result.receivedEvents).hasSize(2);
        assertThat(result.handlerNames).containsExactly("order", "stats");
    }

    @Test
    void shouldRouteStatusChangedPaidOnlyToOrderHandler() throws Exception {
        String json = """
                {"type":"StatusChanged","orderId":"O1","newStatus":"paid","timestamp":"2024-01-01T00:00:00Z"}
                """;

        var result = dispatchAndCollect(json);

        assertThat(result.receivedEvents).hasSize(1);
        assertThat(result.handlerNames).containsExactly("order");
    }

    @Test
    void shouldRouteOrderCancelledToBothHandlers() throws Exception {
        String json = """
                {"type":"OrderCancelled","orderId":"O1","reason":"Changed mind","timestamp":"2024-01-01T00:00:00Z"}
                """;

        var result = dispatchAndCollect(json);

        assertThat(result.receivedEvents).hasSize(2);
        assertThat(result.handlerNames).containsExactly("order", "stats");
    }

    @Test
    void shouldSkipInvalidJsonWithoutThrowing() throws Exception {
        var result = dispatchAndCollect("not valid json");

        assertThat(result.receivedEvents).isEmpty();
        assertThat(result.dispatchResult).isEqualTo(EventDispatcher.DispatchResult.POISON_PILL_SKIPPED);
        assertThat(result.offsetStore.lastSavedOffset).isEqualTo(1);
        assertThat(result.offsetStore.saveCalls).isEqualTo(1);
    }

    @Test
    void shouldSaveNextOffsetOnSuccessfulDispatch() throws Exception {
        var result = dispatchAndCollect("""
                {"type":"OrderCreated","orderId":"O1","userId":"U1","timestamp":"2024-01-01T00:00:00Z"}
                """);

        assertThat(result.dispatchResult).isEqualTo(EventDispatcher.DispatchResult.PROCESSED);
        assertThat(result.offsetStore.lastSavedTopic).isEqualTo("test-topic");
        assertThat(result.offsetStore.lastSavedPartition).isEqualTo(0);
        assertThat(result.offsetStore.lastSavedOffset).isEqualTo(1);
    }

    private DispatchResult dispatchAndCollect(String json) throws Exception {
        List<DomainEvent> receivedEvents = new ArrayList<>();
        List<String> handlerNames = new ArrayList<>();

        ProjectionHandler orderHandler = new RecordingHandler("order", true, receivedEvents, handlerNames);
        ProjectionHandler statsHandler = new RecordingHandler("stats", false, receivedEvents, handlerNames);

        // Stub TransactionManager: выполняет работу с StubConnection без реальной транзакции
        TransactionManager stubTxManager = new StubTransactionManager();
        StubOffsetStore stubOffsetStore = new StubOffsetStore();

        EventDispatcher dispatcher = new EventDispatcher(
                new JacksonEventDeserializer(),
                List.of(orderHandler, statsHandler),
                stubTxManager,
                stubOffsetStore
        );

        ConsumerRecord<String, String> record = new ConsumerRecord<>("test-topic", 0, 0, "key", json);
        EventDispatcher.DispatchResult dispatchResult = dispatcher.dispatch(record);

        return new DispatchResult(receivedEvents, handlerNames, dispatchResult, stubOffsetStore);
    }

    record DispatchResult(
            List<DomainEvent> receivedEvents,
            List<String> handlerNames,
            EventDispatcher.DispatchResult dispatchResult,
            StubOffsetStore offsetStore
    ) {}

    static class RecordingHandler implements ProjectionHandler {
        private final String name;
        private final boolean supportsAll;
        private final List<DomainEvent> receivedEvents;
        private final List<String> handlerNames;

        RecordingHandler(String name, boolean supportsAll, List<DomainEvent> receivedEvents, List<String> handlerNames) {
            this.name = name;
            this.supportsAll = supportsAll;
            this.receivedEvents = receivedEvents;
            this.handlerNames = handlerNames;
        }

        @Override
        public HandleResult handle(DomainEvent event, Connection connection) {
            receivedEvents.add(event);
            handlerNames.add(name);
            return HandleResult.APPLIED;
        }

        @Override
        public boolean supports(DomainEvent event) {
            if (supportsAll) return true;
            return event instanceof OrderCreated
                    || event instanceof OrderCancelled
                    || (event instanceof StatusChanged sc && "delivered".equals(sc.newStatus()));
        }
    }
}
