package uk.gov.idam.service.mq.consumer.configuration;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.commons.lang3.builder.ReflectionToStringBuilder;

public class MqPoolConfig {

    @JsonProperty
    private Integer maxConnections;

    @JsonProperty
    private Integer maximumActiveSessionPerConnection;

    @JsonProperty
    private Boolean blockIfSessionPoolIsFull;

    @JsonProperty
    private Integer idleTimeoutMills;

    @JsonProperty
    private Long expiryTimeoutMills;

    @JsonProperty
    private Boolean createConnectionOnStartup;

    @JsonProperty
    private Long timeBetweenExpirationCheckMillis;

    public Integer getMaxConnections() {
        return maxConnections;
    }

    public Integer getMaximumActiveSessionPerConnection() {
        return maximumActiveSessionPerConnection;
    }

    public Boolean getBlockIfSessionPoolIsFull() {
        return blockIfSessionPoolIsFull;
    }

    public Integer getIdleTimeoutMills() {
        return idleTimeoutMills;
    }

    public Long getExpiryTimeoutMills() {
        return expiryTimeoutMills;
    }

    public Boolean getCreateConnectionOnStartup() {
        return createConnectionOnStartup;
    }

    public Long getTimeBetweenExpirationCheckMillis() {
        return timeBetweenExpirationCheckMillis;
    }

    @Override
    public String toString() {
        return ReflectionToStringBuilder.toString(this);
    }
}
