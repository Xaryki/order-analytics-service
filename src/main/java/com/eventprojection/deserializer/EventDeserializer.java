package com.eventprojection.deserializer;

import com.eventprojection.event.DomainEvent;

public interface EventDeserializer {

    DomainEvent deserialize(String json);
}
