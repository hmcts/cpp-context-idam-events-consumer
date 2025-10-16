package uk.gov.idam.service.mq.consumer.config;


import com.fasterxml.jackson.annotation.JsonProperty;
import io.dropwizard.client.JerseyClientConfiguration;
import org.apache.commons.lang3.builder.ReflectionToStringBuilder;
import org.hibernate.validator.constraints.NotEmpty;
import uk.gov.idam.core.server.config.IdamConfiguration;
import uk.gov.idam.service.mq.consumer.configuration.MqConnectionConfiguration;
import uk.gov.idam.service.mq.consumer.configuration.MqPoolConfig;
import uk.gov.idam.service.mq.consumer.configuration.RedeliveryConfig;

import javax.validation.Valid;
import javax.validation.constraints.NotNull;

public class MqConsumerConfiguration extends IdamConfiguration implements MqConnectionConfiguration {

    @NotEmpty
    @JsonProperty
    private String serviceUrl;

    @NotNull
    @JsonProperty
    public String brokerUrl;

    @Valid
    @NotNull
    @JsonProperty
    private JerseyClientConfiguration httpClient = new JerseyClientConfiguration();

    @Valid
    @JsonProperty
    public MqPoolConfig pool;

    @JsonProperty
    @NotNull
    private String queueName;

    @Valid
    @JsonProperty
    private RedeliveryConfig redeliveryConfig;

    @JsonProperty
    public int shutdownWaitInSeconds = 20;

    @JsonProperty
    public int timeToLiveInSeconds = -1;

    public JerseyClientConfiguration getJerseyClientConfiguration() {
        return httpClient;
    }

    public MqConsumerConfiguration getMqConfiguration() {
        return this;
    }

    public String getServiceUrl() {
        return serviceUrl;
    }

    @Override
    public String getBrokerUrl() {
        return brokerUrl;
    }

    @Override
    public MqPoolConfig getPool() {
        return pool;
    }

    @Override
    public RedeliveryConfig getRedeliveryConfig() {
        return redeliveryConfig;
    }

    @Override
    public int getShutdownWaitInSeconds() {
        return shutdownWaitInSeconds;
    }

    @Override
    public int getTimeToLiveInSeconds() {
        return timeToLiveInSeconds;
    }

    public String getQueueName() {
        return queueName;
    }


    @Override
    public String toString() {
        return ReflectionToStringBuilder.toString(this);
    }
}
