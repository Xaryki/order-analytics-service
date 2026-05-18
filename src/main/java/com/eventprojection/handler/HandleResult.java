package com.eventprojection.handler;

public enum HandleResult {
    APPLIED,
    IGNORED;

    public boolean applied() {
        return this == APPLIED;
    }
}
