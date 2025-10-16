package uk.gov.idam.service.mq.consumer.core;

import com.codahale.metrics.health.HealthCheck;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import io.dropwizard.lifecycle.Managed;
import org.apache.activemq.ActiveMQMessageConsumer;
import org.apache.activemq.jms.pool.PooledMessageConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import uk.gov.idam.service.mq.consumer.exceptions.UnknownMessageTypeException;
import uk.gov.idam.service.mq.consumer.interfaces.MqConsumer;

import javax.jms.Connection;
import javax.jms.ConnectionFactory;
import javax.jms.Destination;
import javax.jms.IllegalStateException;
import javax.jms.JMSException;
import javax.jms.Message;
import javax.jms.MessageConsumer;
import javax.jms.Session;
import javax.jms.TextMessage;
import java.lang.reflect.Field;
import java.security.AccessController;
import java.security.PrivilegedAction;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicBoolean;

public class ActiveMqConsumerHandler implements Managed, Runnable {

    private static final long SLEEP_TIME_MILLS = 5000;
    private static final long WAITING_TIME_TO_RECEIVE_MILLS = 400;
    private static final Field POOLED_MESSAGE_CONSUMER_DELEGATE;
    private static final Logger LOG = LoggerFactory.getLogger(ActiveMqConsumerHandler.class);

    static {
        try {
            POOLED_MESSAGE_CONSUMER_DELEGATE = PooledMessageConsumer.class.getDeclaredField("delegate");
            AccessController.doPrivileged((PrivilegedAction<Object>) () -> {
                POOLED_MESSAGE_CONSUMER_DELEGATE.setAccessible(true);
                return null;
            });
        } catch (NoSuchFieldException e) {
            LOG.error("NoSuchField POOLED_MESSAGE_CONSUMER_DELEGATE", e);
            throw new NoSuchElementException("Error creating and assigning: "
                    + "POOLED_MESSAGE_CONSUMER and setting it to accessible");
        }
    }

    private final long shutdownWaitInSeconds;
    private final String queue;
    private final ConnectionFactory connectionFactory;
    private final MqConsumer consumer;
    private final Thread thread;
    private final AtomicBoolean shouldStop = new AtomicBoolean(false);
    private final AtomicBoolean isReceiving = new AtomicBoolean(false);
    private final RedeliveryPolicyConfigurator redeliveryPolicyConfigurator;

    protected int errorsInARowCount = 0;

    private ActiveMqConsumerHandler(Builder builder) {
        this.queue = builder.queue;
        this.connectionFactory = builder.connectionFactory;
        this.consumer = builder.mqConsumer;
        this.shutdownWaitInSeconds = builder.shutdownWaitInSeconds;
        this.redeliveryPolicyConfigurator = builder.redeliveryConf;

        this.thread = new Thread(this, "Consumer " + queue);
    }

    @Override
    public void start() throws Exception {
        LOG.info("Starting consumer for {}", queue);
        thread.setDaemon(true);
        thread.start();
    }

    @Override
    public void stop() throws Exception {
        LOG.info("Stopping consumer for {} (Going to wait for max {} seconds)",
                queue, shutdownWaitInSeconds);

        shouldStop.set(true);
        thread.join(shutdownWaitInSeconds * 1000);
        if (thread.isAlive()) {
            LOG.error("Giving up waiting for consumer-thread shutdown");
        }
    }

    @SuppressFBWarnings
    private void processMessage(ActiveMQMessageConsumer messageConsumer, Message message) {
        String messageContent;
        try {
            if (message instanceof TextMessage) {
                messageContent = ((TextMessage) message).getText();
            } else {
                throw new UnknownMessageTypeException("Do not know how to handle messages of type "
                        + message.getClass());
            }

            if (messageContent != null) {
                boolean acknowledge = consumer.consume(messageContent);
                if (acknowledge) {
                    message.acknowledge();
                    messageConsumer.acknowledge();
                    messageConsumer.commit();
                } else {
                    messageConsumer.rollback();
                }
            } else {
                LOG.error("This service is not clearing messages due to errors.");
                messageConsumer.rollback();
            }
        } catch (Exception e) {
            LOG.error("Exception encountered while trying to process message. Attempting rollback", e);
            rollback(messageConsumer);
        }
    }

    private static final void rollback(ActiveMQMessageConsumer messageConsumer) {
        try {
            messageConsumer.rollback();
        } catch (JMSException e1) {
            LOG.error("Could not roll back messageConsumer", e1);
        }
    }

    @Override
    public void run() {
        errorsInARowCount = 0;
        while (!shouldStop.get()) {
            try {
                LOG.debug("Setting up consumer for {}", queue);
                final Connection connection = connectionFactory.createConnection();

                redeliveryPolicyConfigurator.configure(connection);

                startConnectionRunReceiver(connection);
            } catch (IllegalStateException e) {
                errorsInARowCount++;
                // Must check for issue #5 - Use less verbose errors when 'The Consumer is closed'
                boolean continuingErrorSituation = errorsInARowCount > 1;
                if ("The Consumer is closed".equals(e.getMessage()) && !continuingErrorSituation) {
                    // This is the first error we see, and it is the 
                    // "javax.jms.IllegalStateException: The Consumer is closed" error LOG as debug.
                    LOG.debug("Consumer is closed - will try to recover", e);
                } else {
                    LOG.error("Uncaught exception - will try to recover", e);
                }
                evaluateContinuingErrors(continuingErrorSituation);
            } catch (JMSException e) {
                LOG.error("JMS exception", e);
                errorsInARowCount++;
                evaluateContinuingErrors(errorsInARowCount > 1);
            }
        }

        LOG.info("Message-checker-thread stopped. Queue: {}", queue);
    }

    private void evaluateContinuingErrors(boolean continuingErrorSituation) {
        // Prevent using too much CPU when it does not work
        if (continuingErrorSituation) {
            LOG.warn("Numbers of errors in a row {} - Going to sleep {} mills before retrying",
                    errorsInARowCount, SLEEP_TIME_MILLS);
            try {
                Thread.sleep(SLEEP_TIME_MILLS);
            } catch (InterruptedException e1) {
                LOG.error("Thread Interrupted exception", e1);
            }
        }
    }

    private void startConnectionRunReceiver(Connection connection) throws JMSException {
        try {
            LOG.debug("Starting connection for ... {}", queue);
            connection.start();
            LOG.debug("Creating session with Session.Client_Acknowledge: {}", Session.CLIENT_ACKNOWLEDGE);
            final Session session = connection.createSession(false, Session.CLIENT_ACKNOWLEDGE);

            prepareConsumerAndStartReceiving(session);
        } finally {
            connection.close();
        }
    }

    private void prepareConsumerAndStartReceiving(Session session) throws JMSException {
        try {
            final Destination destination = session.createQueue(queue);
            final MessageConsumer rawMessageConsumer = session.createConsumer(destination);
            final ActiveMQMessageConsumer messageConsumer =
                    convertToActiveMQMessageConsumer(rawMessageConsumer);

            redeliveryPolicyConfigurator.configure(messageConsumer);

            startReceiving(messageConsumer);
        } finally {
            session.close();
        }
    }

    private void startReceiving(ActiveMQMessageConsumer messageConsumer) throws JMSException {
        try {
            LOG.debug("Started listening for messages on {}", queue);

            isReceiving.set(true);
            runReceiveLoop(messageConsumer);
        } finally {
            isReceiving.set(false);
            messageConsumer.close();
        }
    }


    private static ActiveMQMessageConsumer convertToActiveMQMessageConsumer(
            MessageConsumer rawMessageConsumer) throws IllegalStateException {
        if (rawMessageConsumer instanceof ActiveMQMessageConsumer) {
            return (ActiveMQMessageConsumer) rawMessageConsumer;
        } else if (rawMessageConsumer instanceof PooledMessageConsumer) {
            try {
                return (ActiveMQMessageConsumer)
                        POOLED_MESSAGE_CONSUMER_DELEGATE.get(rawMessageConsumer);
            } catch (IllegalAccessException e) {
                LOG.error("Problems trying to convertToActiveMQMessageConsumer from {}",
                        rawMessageConsumer.getClass(), e);
                throw new IllegalStateException("Error extracting ActiveMQMessageConsumer from "
                        + rawMessageConsumer.getClass());
            }
        } else {
            throw new IllegalStateException(
                    "Unable to convert messageConsumer to ActiveMQ version '"
                            + rawMessageConsumer.getClass() + "' to ActiveMQMessageConsumer");
        }
    }

    private void runReceiveLoop(ActiveMQMessageConsumer messageConsumer) throws JMSException {
        while (!shouldStop.get()) {
            Message message = messageConsumer.receive(WAITING_TIME_TO_RECEIVE_MILLS);
            errorsInARowCount = 0;
            if (message != null) {
                processMessage(messageConsumer, message);
            }
        }
    }

    public HealthCheck getHealthCheck() {
        return new HealthCheck() {
            @Override
            protected Result check() throws Exception {
                if (isReceiving.get()) {
                    return Result.healthy("Is receiving from " + queue);
                }
                return Result.unhealthy("Is NOT receiving from " + queue);
            }
        };
    }

    public static class Builder {
        private RedeliveryPolicyConfigurator redeliveryConf;
        private String queue;
        private ConnectionFactory connectionFactory;
        private MqConsumer mqConsumer;
        private long shutdownWaitInSeconds;

        public Builder withRedeliveryPolicyConfigurator(RedeliveryPolicyConfigurator conf) {
            redeliveryConf = conf;
            return this;
        }

        public Builder withDestination(String dest) {
            queue = dest;
            return this;
        }

        public Builder withConnectionFactory(ConnectionFactory connection) {
            connectionFactory = connection;
            return this;
        }

        public Builder withConsumer(MqConsumer consumer) {
            mqConsumer = consumer;
            return this;
        }

        public Builder withShutDownWait(long shutDownValue) {
            shutdownWaitInSeconds = shutDownValue;
            return this;
        }

        public ActiveMqConsumerHandler build() {
            return new ActiveMqConsumerHandler(this);
        }
    }
}
