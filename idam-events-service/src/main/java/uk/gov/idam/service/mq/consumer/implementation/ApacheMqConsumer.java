package uk.gov.idam.service.mq.consumer.implementation;

import org.apache.commons.io.IOUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import uk.gov.idam.account.messaging.events.AccountEvent;
import uk.gov.idam.core.exception.IdamException;
import uk.gov.idam.core.server.logging.IdamLoggers;
import uk.gov.idam.organisation.messaging.events.OrganisationEvent;
import uk.gov.idam.service.mq.consumer.interfaces.MqConsumer;
import uk.gov.moj.cpp.messaging.common.envelope.Envelope;
import uk.gov.moj.cpp.messaging.common.marshalling.MarshallingService;
import uk.gov.moj.cpp.messaging.common.metadata.Metadata;

import javax.ws.rs.client.Client;
import javax.ws.rs.client.Entity;
import javax.ws.rs.client.WebTarget;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.Response.Status.Family;
import java.io.IOException;
import java.util.Optional;
import java.util.UUID;

public class ApacheMqConsumer implements MqConsumer {

    private static final Logger LOG = LoggerFactory.getLogger(ApacheMqConsumer.class);
    private static final String CONTENT_TYPE_TEMPLATE = "application/vnd.%s+json";
    private static final Logger AUDIT = LoggerFactory.getLogger(IdamLoggers.AUDIT.name());
    private final MarshallingService marshallingService;
    private Client jerseyClient;
    private String cpEventsURL;

    public ApacheMqConsumer(Client jerseyClient, String cpEventsURL, MarshallingService marshallingService) {
        this.jerseyClient = jerseyClient;
        this.cpEventsURL = cpEventsURL;
        this.marshallingService = marshallingService;
    }

    @Override
    public boolean consume(String messageContent) {
        WebTarget target = jerseyClient.target(cpEventsURL);

        return sendMqMessage(target, messageContent);
    }

    private Boolean sendMqMessage(WebTarget target, String messageContent) {

        Envelope<Metadata> envelope = null;
        Integer respCode = null;
        Exception exception = null;
        try {
            LOG.debug("Message consumed and now processing: {}", messageContent);
            envelope = getEnvelope(messageContent);
            Metadata metadata = envelope.getMetadata();

            Response resp = target
                    .request()
                    .post(Entity.entity(messageContent, String.format(CONTENT_TYPE_TEMPLATE, metadata.getName())));

            respCode = resp.getStatus();
            resp.close();
            if (isFailure(resp.getStatusInfo().getFamily())) {
                throw new IdamException("Response was an Error of: " + respCode);
            }
            return true;
        } catch (Exception e) {
            exception = e;
            LOG.error("Error while trying to process the message", e);
        } finally {
            recordAuditEntry(envelope, respCode, exception);
        }

        return false;
    }

    private void recordAuditEntry(Envelope<Metadata> envelope, Integer responseCode, Exception ex) {

        if (envelope == null) {
            AUDIT.info("Message couldn't be parsed", ex);
            return;
        }
        Object message = envelope.getMessage();
        Metadata metadata = envelope.getMetadata();
        String name = metadata.getName();
        String id = Optional.ofNullable(metadata.getId())
                .map(UUID::toString).orElse("unknown");
        if (message instanceof AccountEvent) {
            AccountEvent event = (AccountEvent) message;
            AUDIT.info("Account Event of type {}, userId: {}, cpp response: {}, message creation: {}, message id: {}",
                    name, event.getIdamId(), responseCode,
                    event.getTimeTriggered().toString(), id, ex);
        } else if (message instanceof OrganisationEvent) {
            OrganisationEvent event = (OrganisationEvent) message;
            AUDIT.info("Organisation Event of type {}, orgId: {}, cpp response: {}, message creation: {}, message id: {}",
                    name, event.getIdamOrganisationId(), responseCode,
                    event.getTimeTriggered().toString(), id, ex);
        } else {
            AUDIT.info("Unknown event type: {}, message id: {}, cpp response: {}",
                    name, id, responseCode, ex);
        }
    }

    private Envelope<Metadata> getEnvelope(String message) {
        try {
            return marshallingService.unmarshal(null, IOUtils.toInputStream(message));
        } catch (IOException e) {
            throw new IdamException("Failed to extract message metadata", e);
        }
    }

    private boolean isFailure(Family family) {
        return family == Family.CLIENT_ERROR || family == Family.SERVER_ERROR;
    }
}
