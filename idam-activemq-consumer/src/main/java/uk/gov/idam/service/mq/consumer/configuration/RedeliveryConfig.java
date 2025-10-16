package uk.gov.idam.service.mq.consumer.configuration;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.commons.lang3.builder.ReflectionToStringBuilder;

public class RedeliveryConfig {

    @JsonProperty
    private long initialRedeliveryDelay;

    @JsonProperty
    private long maximumRedeliveryDelay;

    @JsonProperty
    private int maximumRedeliveries;

    @JsonProperty
    private boolean useExponentialBackOff;

    @JsonProperty
    private long backOffMultiplier;

    @JsonProperty
    private int prefetchSize;

    public long getInitialRedeliveryDelay() {
        return initialRedeliveryDelay;
    }

    public long getMaximumRedeliveryDelay() {
        return maximumRedeliveryDelay;
    }

    public int getMaximumRedeliveries() {
        return maximumRedeliveries;
    }

    public boolean isUseExponentialBackOff() {
        return useExponentialBackOff;
    }

    public long getBackOffMultiplier() {
        return backOffMultiplier;
    }

    public int getPrefetchSize() { return prefetchSize; }

    @Override
    public String toString() {
        return ReflectionToStringBuilder.toString(this);
    }
}
