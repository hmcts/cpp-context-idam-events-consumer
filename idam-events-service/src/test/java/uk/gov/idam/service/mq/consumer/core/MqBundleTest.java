package uk.gov.idam.service.mq.consumer.core;

import io.dropwizard.setup.Environment;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.runners.MockitoJUnitRunner;
import uk.gov.idam.service.mq.consumer.config.MqConsumerConfiguration;
import uk.gov.idam.service.mq.consumer.configuration.MqPoolConfig;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.when;

@RunWith(MockitoJUnitRunner.class)
@SuppressWarnings("PMD.TooManyStaticImports")
public class MqBundleTest {

    @Mock
    private Environment environment;
    @Mock
    private MqConsumerConfiguration configuration;
    @Mock
    private MqBundle bundle;

    @Test
    public void testRun() throws Exception {
        when(configuration.getBrokerUrl()).thenReturn("brokerUrl");
        when(configuration.getTimeToLiveInSeconds()).thenReturn(1);
        doCallRealMethod().when(bundle).run(configuration, environment);
        bundle.run(configuration, environment);
    }

    @Test
    public void testRunWithNullMqEndpointsAndZeroTimeToLive() throws Exception {
        when(configuration.getBrokerUrl()).thenReturn("brokerUrl");
        when(configuration.getTimeToLiveInSeconds()).thenReturn(0);
        doCallRealMethod().when(bundle).run(configuration, environment);
        bundle.run(configuration, environment);
    }

    @Test
    public void testMqConfiguration() {
        MqConsumerConfiguration config = new MqConsumerConfiguration();
        assertNotNull(config.getJerseyClientConfiguration());
        assertNotNull(config.getMqConfiguration());
        assertNull(config.getServiceUrl());
        assertNull(config.getBrokerUrl());
        assertNull(config.getPool());
        assertNull(config.getRedeliveryConfig());
        assertEquals(20, config.getShutdownWaitInSeconds());
        assertEquals(-1, config.getTimeToLiveInSeconds());
        assertNull(config.getQueueName());
        assertNotNull(config.toString());
    }

    @Test
    public void testMqPoolConfig() {
        MqPoolConfig config = new MqPoolConfig();
        assertNotNull(config.toString());
    }

}
