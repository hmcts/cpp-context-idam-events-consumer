package uk.gov.idam.service.mq.consumer.configuration;

public interface MqConnectionConfiguration {

    String getBrokerUrl();

    MqPoolConfig getPool();

    RedeliveryConfig getRedeliveryConfig();

    int getShutdownWaitInSeconds();

    int getTimeToLiveInSeconds();
}
