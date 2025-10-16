package uk.gov.idam.service.mq.consumer.core;

import io.dropwizard.setup.Environment;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.jms.pool.PooledConnectionFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import uk.gov.idam.service.mq.consumer.configuration.MqConnectionConfiguration;
import uk.gov.idam.service.mq.consumer.configuration.MqPoolConfig;
import uk.gov.idam.service.mq.consumer.interfaces.MqConsumer;


public class ActiveMqConsumerBundle<T extends MqConnectionConfiguration> extends MqBundle<T> {

    private static final Logger LOG = LoggerFactory.getLogger(ActiveMqConsumerBundle.class);

    private RedeliveryPolicyConfigurator redeliveryPolicyConfigurator = null;
    private PooledConnectionFactory connectionFactory = null;
    private long shutdownWaitInSeconds;

    @Override
    public void bespokeRunProcess(MqConnectionConfiguration configuration, Environment environment) {
        connectionFactory = new PooledConnectionFactory();
        configurePool(configuration.getPool());
        shutdownWaitInSeconds = configuration.getShutdownWaitInSeconds();
        realConnectionFactory = new ActiveMQConnectionFactory(configuration.getBrokerUrl());
        redeliveryPolicyConfigurator = new RedeliveryPolicyConfigurator(configuration);
        redeliveryPolicyConfigurator.configure((ActiveMQConnectionFactory) realConnectionFactory);
        connectionFactory.setConnectionFactory(realConnectionFactory);

        environment.lifecycle().manage(this);
    }

    // This must be used during run-phase
    public void registerReceiver(String destination, MqConsumer consumer) {
        ActiveMqConsumerHandler handler = new ActiveMqConsumerHandler.Builder()
                .withDestination(destination)
                .withConnectionFactory(connectionFactory)
                .withConsumer(consumer)
                .withShutDownWait(shutdownWaitInSeconds)
                .withRedeliveryPolicyConfigurator(redeliveryPolicyConfigurator)
                .build();

        privateRegisterReceiver(destination, handler);
    }

    private void privateRegisterReceiver(String destination, ActiveMqConsumerHandler handler) {
        environment.lifecycle().manage(handler);
        environment.healthChecks().register("ActiveMQ receiver for " + destination, handler.getHealthCheck());
    }

    protected void configurePool(MqPoolConfig poolConfig) {
        if (poolConfig == null) {
            return;
        }

        if (poolConfig.getMaxConnections() != null) {
            connectionFactory.setMaxConnections(poolConfig.getMaxConnections());
        }

        if (poolConfig.getMaximumActiveSessionPerConnection() != null) {
            connectionFactory.setMaximumActiveSessionPerConnection(poolConfig.getMaximumActiveSessionPerConnection());
        }

        if (poolConfig.getBlockIfSessionPoolIsFull() != null) {
            connectionFactory.setBlockIfSessionPoolIsFull(poolConfig.getBlockIfSessionPoolIsFull());
        }

        if (poolConfig.getIdleTimeoutMills() != null) {
            connectionFactory.setIdleTimeout(poolConfig.getIdleTimeoutMills());
        }

        if (poolConfig.getExpiryTimeoutMills() != null) {
            connectionFactory.setExpiryTimeout(poolConfig.getExpiryTimeoutMills());
        }

        if (poolConfig.getCreateConnectionOnStartup() != null) {
            connectionFactory.setCreateConnectionOnStartup(poolConfig.getCreateConnectionOnStartup());
        }

        if (poolConfig.getTimeBetweenExpirationCheckMillis() != null) {
            connectionFactory.setTimeBetweenExpirationCheckMillis(poolConfig.getTimeBetweenExpirationCheckMillis());
        }
    }

    @Override
    public void start() throws Exception {
        LOG.info("Starting activeMQ client");
        connectionFactory.start();
    }

    @Override
    public void stop() throws Exception {
        LOG.info("Stopping activeMQ client");
        connectionFactory.stop();
    }

}
