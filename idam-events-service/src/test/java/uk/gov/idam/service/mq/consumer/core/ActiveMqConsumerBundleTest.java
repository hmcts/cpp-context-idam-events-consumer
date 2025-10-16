package uk.gov.idam.service.mq.consumer.core;

import com.codahale.metrics.health.HealthCheckRegistry;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.dropwizard.jersey.setup.JerseyEnvironment;
import io.dropwizard.lifecycle.setup.LifecycleEnvironment;
import io.dropwizard.setup.Environment;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.runners.MockitoJUnitRunner;
import uk.gov.idam.service.mq.consumer.configuration.MqConnectionConfiguration;
import uk.gov.idam.service.mq.consumer.configuration.MqPoolConfig;
import uk.gov.idam.service.mq.consumer.configuration.RedeliveryConfig;

import static org.mockito.Mockito.when;

@RunWith(MockitoJUnitRunner.class)
public class ActiveMqConsumerBundleTest {

    @Mock
    private MqConnectionConfiguration configuration;
    @Mock
    private Environment environment;
    @Mock
    private JerseyEnvironment jerseyEnv;
    @Mock
    private LifecycleEnvironment lifecycleEnv;
    @Mock
    private HealthCheckRegistry hcRegistry;
    @Mock
    private MqPoolConfig poolConfig;
    @Mock
    private RedeliveryConfig redeliveryConfig;

    private ObjectMapper objectMapper = new ObjectMapper();

    private ActiveMqConsumerBundle bundle;

    private static final String MQ_POOL_CONFIG =
            "{"
                    + "\"maxConnections\":\"1\","
                    + "\"maximumActiveSessionPerConnection\":\"1\","
                    + "\"blockIfSessionPoolIsFull\":\"true\","
                    + "\"idleTimeoutMills\" : \"30000\","
                    + "\"expiryTimeoutMills\" : \"30000\","
                    + "\"createConnectionOnStartup\" : \"true\","
                    + "\"timeBetweenExpirationCheckMillis\" : \"30000\""
                    + "}";

    @Before
    public void setup() {
        bundle = new ActiveMqConsumerBundle();

        when(configuration.getBrokerUrl()).thenReturn("BROKER_URL");
        when(environment.jersey()).thenReturn(jerseyEnv);
        when(environment.lifecycle()).thenReturn(lifecycleEnv);
        when(environment.healthChecks()).thenReturn(hcRegistry);
    }

    @Test
    public void testBespokeRunProcessWithPoolValues() throws Exception {
        MqPoolConfig pool = objectMapper.readValue(MQ_POOL_CONFIG, MqPoolConfig.class);
        when(configuration.getPool()).thenReturn(pool);
        when(configuration.getRedeliveryConfig()).thenReturn(redeliveryConfig);
        bundle.bespokeRunProcess(configuration, environment);
    }

    @Test
    public void testBespokeRunProcessWithoutPoolValues() {
        when(configuration.getPool()).thenReturn(poolConfig);
        when(configuration.getRedeliveryConfig()).thenReturn(redeliveryConfig);
        bundle.bespokeRunProcess(configuration, environment);
    }

    @Test
    public void testBespokeRunProcessWithNullPool() {
        when(configuration.getRedeliveryConfig()).thenReturn(redeliveryConfig);
        bundle.bespokeRunProcess(configuration, environment);
    }

}
