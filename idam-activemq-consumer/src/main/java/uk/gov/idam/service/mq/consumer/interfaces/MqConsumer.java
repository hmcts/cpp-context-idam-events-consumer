package uk.gov.idam.service.mq.consumer.interfaces;

public interface MqConsumer {

    boolean consume(String messageContent);
}