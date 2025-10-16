package uk.gov.idam.service.mq.consumer.core;

import com.codahale.metrics.health.HealthCheck;
import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQMessageConsumer;
import org.apache.activemq.command.ActiveMQObjectMessage;
import org.apache.activemq.command.ActiveMQTextMessage;
import org.apache.activemq.jms.pool.PooledMessageConsumer;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Matchers;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.runners.MockitoJUnitRunner;
import uk.gov.idam.service.mq.consumer.interfaces.MqConsumer;

import javax.jms.ConnectionFactory;
import javax.jms.JMSException;
import javax.jms.MessageConsumer;
import javax.jms.Queue;
import javax.jms.Session;
import java.util.concurrent.TimeUnit;

import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@SuppressWarnings("PMD.EmptyCatchBlock")
@RunWith(MockitoJUnitRunner.class)
public class ActiveMqConsumerHandlerTest {

    private static final String DESTINATION = "QUEUE";

    @Mock
    private ConnectionFactory connectionFactory;
    @Mock
    private MqConsumer consumer;
    @Mock
    private ActiveMQConnection connection;
    @Mock
    private Session session;
    @Mock
    private Queue destination;
    @Mock
    private ActiveMQMessageConsumer messageConsumer;
    @Mock
    private RedeliveryPolicyConfigurator redeliveryConf;

    private ActiveMQTextMessage message = new ActiveMQTextMessage();

    private ActiveMqConsumerHandler handler;

    @Before
    public void setup() throws Exception {

        long shutdownWaitInSeconds = 1L;

        handler = new ActiveMqConsumerHandler.Builder()
                .withDestination(DESTINATION)
                .withConnectionFactory(connectionFactory)
                .withConsumer(consumer)
                .withShutDownWait(shutdownWaitInSeconds)
                .withRedeliveryPolicyConfigurator(redeliveryConf)
                .build();

        when(connectionFactory.createConnection()).thenReturn(connection);
        when(connection.createSession(false, Session.CLIENT_ACKNOWLEDGE)).thenReturn(session);
        when(session.createQueue(DESTINATION)).thenReturn(destination);
        when(session.createConsumer(destination)).thenReturn(messageConsumer);

        // throw exception on second call to break out of runReceieveLoop() method.
        when(messageConsumer.receive(Matchers.anyLong())).thenReturn(message).thenThrow(new RuntimeException("Exiting" +
                " receive loop."));
    }

    @Test
    public void testStart() throws Exception {
        handler.start();
    }

    @Test
    public void testStop() throws Exception {
        handler.start();
        handler.stop();
    }

    @Test
    public void testStopGiveUpWaiting() throws Exception {
        handler = new ActiveMqConsumerHandler.Builder()
                .withDestination(DESTINATION)
                .withConnectionFactory(connectionFactory)
                .withConsumer(consumer)
                .withShutDownWait(0L)
                .build();
        handler.start();
        handler.stop();
    }

    @Test
    public void testRunWithPooledMessageConsumer() throws Exception {
        PooledMessageConsumer pooledConsumer = Mockito.mock(PooledMessageConsumer.class);
        when(session.createConsumer(destination)).thenReturn(pooledConsumer);

        runConsumerAndSwallowErrors();

        verify(messageConsumer, never()).rollback();
    }

    private void runConsumerAndSwallowErrors() {
        try {
            handler.run();
            Assert.fail("An exception must be thrown.");
        } catch (RuntimeException e) {
            e.printStackTrace();
        }
    }

    @Test
    public void testRunWithUnknownMessageConsumer() throws Exception {
        MessageConsumer messageConsumer = Mockito.mock(MessageConsumer.class);
        when(session.createConsumer(destination)).thenReturn(messageConsumer);

        Thread t = new Thread(() -> {
            runConsumerAndSwallowErrors();
        });
        t.start();
        handler.stop();
    }

    @Test
    public void testRunJMSException() throws Exception {
        when(connectionFactory.createConnection()).thenThrow(new JMSException("Error creating session."))
                .thenThrow(new JMSException("Error creating session."))
                .thenThrow(new RuntimeException("Stopping run loop."));

        runConsumerAndSwallowErrors();

        verify(messageConsumer, never()).rollback();
    }

    @Test
    public void testRunUnknownMessageType() throws Exception {
        ActiveMQObjectMessage unknownMessage = new ActiveMQObjectMessage();
        when(messageConsumer.receive(Matchers.anyLong())).thenReturn(unknownMessage).thenThrow(new RuntimeException
                ("Exiting receive loop."));

        runConsumerAndSwallowErrors();
        verify(messageConsumer, never()).acknowledge();
        verify(messageConsumer, atLeast(1)).rollback();
    }

    @Test
    public void testRunInvalidMessage() throws Exception {

        runConsumerAndSwallowErrors();

        verify(consumer, never()).consume(null);
        verify(messageConsumer, never()).acknowledge();
        verify(messageConsumer, atLeast(1)).rollback();
    }

    @Test
    public void testRunNotJsonMessage() throws Exception {

        runConsumerAndSwallowErrors();

        verify(consumer, never()).consume(null);
        verify(messageConsumer, never()).acknowledge();
        verify(messageConsumer, atLeast(1)).rollback();
    }

    @Test
    public void testRunSuccess() throws Exception {
        String messageContent = "{\"IDAMMessageType\":\"UserEnrolmentNotification\",\"IDAMTimestamp\":\"01012014\"," +
                "\"IDAMUserIdentifier\":\"test1\"}";
        message = new ActiveMQTextMessage();
        message.setText("{\"IDAMMessageType\":\"UserEnrolmentNotification\",\"IDAMTimestamp\":\"01012014\"," +
                "\"IDAMUserIdentifier\":\"test1\"}");

        when(messageConsumer.receive(Matchers.anyLong())).thenReturn(message).thenThrow(new RuntimeException("Exiting" +
                " receive loop."));
        when(consumer.consume(messageContent)).thenReturn(true);

        runConsumerAndSwallowErrors();

        verify(consumer, atLeast(1)).consume(messageContent);
        verify(messageConsumer, never()).rollback();
    }

    @Test
    public void testGetHealthCheck() throws Exception {
        HealthCheck check = handler.getHealthCheck();
        Assert.assertNotNull(check);
        Assert.assertFalse(check.execute().isHealthy());

        Thread t = new Thread(() -> {
            try {
                when(messageConsumer.receive(Matchers.anyLong())).thenReturn(message);
                runConsumerAndSwallowErrors();
            } catch (Exception e) {
                e.printStackTrace();
            }
        });

        t.start();

        t.join(TimeUnit.SECONDS.toMillis(2));

        check = handler.getHealthCheck();
        Assert.assertNotNull(check);
        Assert.assertTrue(check.execute().isHealthy());
        when(messageConsumer.receive(Matchers.anyLong())).thenThrow(new RuntimeException("Exiting receive loop."));
    }
}
