package uk.gov.idam.service.mq.consumer.core;

import com.google.common.collect.Lists;

import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.ActiveMQMessageConsumer;
import org.apache.activemq.ActiveMQPrefetchPolicy;

import org.apache.activemq.RedeliveryPolicy;
import org.apache.activemq.broker.region.policy.RedeliveryPolicyMap;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.jms.pool.PooledConnection;
import uk.gov.idam.service.mq.consumer.configuration.MqConnectionConfiguration;
import uk.gov.idam.service.mq.consumer.configuration.RedeliveryConfig;

import javax.jms.Connection;
import javax.jms.JMSException;

public class RedeliveryPolicyConfigurator {

    private static final String MATCH_ALL_QUEUES = ">";

    private final RedeliveryConfig redeliveryConfig;

    public RedeliveryPolicyConfigurator(MqConnectionConfiguration config) {
        this(config.getRedeliveryConfig());
    }

    public RedeliveryPolicyConfigurator(RedeliveryConfig redeliveryConfig) {
        this.redeliveryConfig = redeliveryConfig;
    }

    private RedeliveryPolicy createRedeliveryPolicy() {
        RedeliveryPolicy redeliveryPolicy = new RedeliveryPolicy();
        redeliveryPolicy.setInitialRedeliveryDelay(redeliveryConfig.getInitialRedeliveryDelay());
        redeliveryPolicy.setMaximumRedeliveryDelay(redeliveryConfig.getMaximumRedeliveryDelay());
        redeliveryPolicy.setMaximumRedeliveries(redeliveryConfig.getMaximumRedeliveries());
        redeliveryPolicy.setUseExponentialBackOff(redeliveryConfig.isUseExponentialBackOff());
        redeliveryPolicy.setBackOffMultiplier(redeliveryConfig.getBackOffMultiplier());
        return redeliveryPolicy;
    }

    private ActiveMQPrefetchPolicy createPrefetchPolicy() {
        ActiveMQPrefetchPolicy prefetchPolicy = new ActiveMQPrefetchPolicy();
        prefetchPolicy.setQueuePrefetch(redeliveryConfig.getPrefetchSize());
        return prefetchPolicy;
    }

    private RedeliveryPolicyMap createRedeliveryPolicyMap(RedeliveryPolicy policy) {
        RedeliveryPolicy redeliveryPolicyEntry = policy.copy();
        redeliveryPolicyEntry.setQueue(MATCH_ALL_QUEUES);

        RedeliveryPolicyMap redeliveryPolicyMap = new RedeliveryPolicyMap();
        redeliveryPolicyMap.setDefaultEntry(policy);
        redeliveryPolicyMap.setRedeliveryPolicyEntries(Lists.newArrayList(redeliveryPolicyEntry));
        redeliveryPolicyMap.put(new ActiveMQQueue(MATCH_ALL_QUEUES), policy.copy());

        return redeliveryPolicyMap;
    }

    public void configure(ActiveMQConnectionFactory connectionFactory) {
        RedeliveryPolicy defaultRedeliveryPolicy = createRedeliveryPolicy();

        connectionFactory.setNonBlockingRedelivery(true);
        connectionFactory.setRedeliveryPolicy(defaultRedeliveryPolicy.copy());
        connectionFactory.setRedeliveryPolicyMap(createRedeliveryPolicyMap(defaultRedeliveryPolicy));
    }

    public void configure(ActiveMQMessageConsumer messageConsumer) {
        messageConsumer.setRedeliveryPolicy(createRedeliveryPolicy());
    }

    public void configure(ActiveMQConnection connection) {
        RedeliveryPolicy defaultRedeliveryPolicy = createRedeliveryPolicy();

        connection.setNonBlockingRedelivery(true);
        connection.setRedeliveryPolicy(defaultRedeliveryPolicy.copy());
        connection.setRedeliveryPolicyMap(createRedeliveryPolicyMap(defaultRedeliveryPolicy));
        connection.setPrefetchPolicy(createPrefetchPolicy());
    }

    public void configure(PooledConnection connection) throws JMSException {
        configure((ActiveMQConnection) connection.getConnection());
    }

    public void configure(Connection connection) throws JMSException {
        if (connection instanceof ActiveMQConnection) {
            configure((ActiveMQConnection) connection);
        } else if (connection instanceof PooledConnection) {
            configure((PooledConnection) connection);
        } else {
            throw new IllegalArgumentException("Unexpected instance of connection: " + connection);
        }
    }
}
