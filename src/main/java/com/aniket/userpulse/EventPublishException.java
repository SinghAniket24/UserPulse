package com.aniket.userpulse;

public class EventPublishException extends RuntimeException {

    public EventPublishException(Throwable cause) {
        super("Could not publish activity event", cause);
    }
}
