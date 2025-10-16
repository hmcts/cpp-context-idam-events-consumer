package uk.gov.idam.service.mq.consumer.core;

import io.dropwizard.testing.ResourceHelpers;
import io.dropwizard.testing.junit.DropwizardAppRule;
import org.junit.AfterClass;
import org.junit.ClassRule;
import org.junit.Test;
import uk.gov.idam.service.mq.consumer.config.MqConsumerConfiguration;

import static org.junit.Assert.assertEquals;


public class ConsumerServiceCoreTest {

    @ClassRule
    public static final DropwizardAppRule<MqConsumerConfiguration> RULE =
            new DropwizardAppRule<>(ConsumerServiceCore.class,
                    ResourceHelpers.resourceFilePath("config.yml"));

    @AfterClass
    public static void tearDown() throws Exception {
        RULE.getEnvironment().getApplicationContext().stop();
    }

    @Test
    public void ConsumerServiceCoreCoverageTest() {
        assertEquals("ConsumerServiceCore", RULE.getApplication().getName());
    }


}
