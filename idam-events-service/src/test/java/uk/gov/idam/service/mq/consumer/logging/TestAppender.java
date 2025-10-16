package uk.gov.idam.service.mq.consumer.logging;

import ch.qos.logback.classic.spi.LoggingEvent;
import ch.qos.logback.core.AppenderBase;

import java.util.ArrayList;
import java.util.List;

public class TestAppender extends AppenderBase<LoggingEvent> {
    private static List<LoggingEvent> events = new ArrayList<>();

    public static List<LoggingEvent> getEvents() {
        return events;
    }

    @Override
    protected void append(LoggingEvent e) {
        events.add(e);
    }
}