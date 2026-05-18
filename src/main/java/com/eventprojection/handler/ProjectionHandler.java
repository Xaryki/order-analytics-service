package com.eventprojection.handler;

import com.eventprojection.event.DomainEvent;

import java.sql.Connection;
import java.sql.SQLException;

public interface ProjectionHandler {

    HandleResult handle(DomainEvent event, Connection connection) throws SQLException;

    boolean supports(DomainEvent event);

    default boolean isPrimaryHandler() {
        return false;
    }

    default boolean requiresAppliedPrimaryHandler() {
        return false;
    }
}
