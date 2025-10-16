package uk.gov.idam.service.mq.consumer.core;

import com.google.common.base.Optional;
import io.dropwizard.ConfiguredBundle;
import io.dropwizard.lifecycle.Managed;
import io.dropwizard.setup.Bootstrap;
import io.dropwizard.setup.Environment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import uk.gov.idam.service.mq.consumer.configuration.MqConnectionConfiguration;

import javax.jms.ConnectionFactory;


public abstract class MqBundle<T extends MqConnectionConfiguration> implements ConfiguredBundle<T>, Managed {

    private static final Logger LOG = LoggerFactory.getLogger(MqBundle.class);
    protected ConnectionFactory realConnectionFactory;

    protected Environment environment;
    protected Optional<Integer> defaultTimeToLiveInSeconds;

    @Override
    public void run(MqConnectionConfiguration configuration, Environment environment) throws Exception {
        this.environment = environment;
        final String brokerUrl = configuration.getBrokerUrl();
        final int configuredTTL = configuration.getTimeToLiveInSeconds();
        this.defaultTimeToLiveInSeconds = Optional.fromNullable(configuredTTL > 0 ? configuredTTL : null);
        LOG.info("Setting up activeMq with brokerUrl {}", brokerUrl);

        bespokeRunProcess(configuration, environment);
    }

    public abstract void bespokeRunProcess(MqConnectionConfiguration configuration, Environment environment);

    @Override
    public void initialize(Bootstrap<?> bootstrap) {

    }

    @Override
    public abstract void start() throws Exception;

    @Override
    public abstract void stop() throws Exception;

}
