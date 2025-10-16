package uk.gov.idam.service.mq.consumer.core;

import io.dropwizard.client.JerseyClientBuilder;
import io.dropwizard.setup.Bootstrap;
import io.dropwizard.setup.Environment;
import uk.gov.idam.core.server.IDAMService;
import uk.gov.idam.service.mq.consumer.config.MqConsumerConfiguration;
import uk.gov.idam.service.mq.consumer.implementation.ApacheMqConsumer;
import uk.gov.idam.service.mq.consumer.interfaces.MqConsumer;
import uk.gov.moj.cpp.common.messaging.common.JacksonMarshallingService;
import uk.gov.moj.cpp.messaging.common.marshalling.HeaderExtractionService;
import uk.gov.moj.cpp.messaging.common.marshalling.MarshallingService;
import uk.gov.moj.cpp.messaging.common.naming.DefaultNameRegistry;
import uk.gov.moj.cpp.messaging.cqrs.service.DefaultEnvelopeBuilderFactory;

import javax.ws.rs.client.Client;
import java.util.HashMap;
import java.util.Map;


public class ConsumerServiceCore extends IDAMService<MqConsumerConfiguration> {

    private ActiveMqConsumerBundle activeMqConsumerBundle;

    public static void main(String[] args) throws Exception {
        new ConsumerServiceCore().run(args);
    }

    @Override
    public void initialize(Bootstrap<MqConsumerConfiguration> bootstrap) {
        this.activeMqConsumerBundle = new ActiveMqConsumerBundle<MqConsumerConfiguration>();
        bootstrap.addBundle(activeMqConsumerBundle);
    }

    @Override
    public void run(MqConsumerConfiguration config, Environment environment) throws Exception {
        super.run(config, environment);
        environment.jersey().disable();

        final Map<String, Class<?>> messageMappings = new HashMap<>();

        messageMappings.putAll(uk.gov.idam.organisation.messaging.MessageMappings.MESSAGE_NAME_TO_CLASS);
        messageMappings.putAll(uk.gov.idam.account.messaging.MessageMappings.MESSAGE_NAME_TO_CLASS);

        final Client client = new JerseyClientBuilder(environment)
                .using(config.getJerseyClientConfiguration())
                .build(getName());

        final MarshallingService marshallingService = new JacksonMarshallingService(
                environment.getObjectMapper(),
                new DefaultNameRegistry(messageMappings),
                new DefaultEnvelopeBuilderFactory(),
                new HeaderExtractionService()
        );

        MqConsumer consumerServices = new ApacheMqConsumer(client, config.getServiceUrl(), marshallingService);

        activeMqConsumerBundle.registerReceiver(
                config.getQueueName(),
                consumerServices
        );
    }

    @Override
    protected String getServiceName() {
        return "idam-events-consumer";
    }

}
