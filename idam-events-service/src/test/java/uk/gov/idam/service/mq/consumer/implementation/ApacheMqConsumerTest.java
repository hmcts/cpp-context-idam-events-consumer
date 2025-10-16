package uk.gov.idam.service.mq.consumer.implementation;

import ch.qos.logback.classic.spi.LoggingEvent;
import org.glassfish.jersey.client.JerseyInvocation.Builder;
import org.glassfish.jersey.client.JerseyWebTarget;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Matchers;
import org.mockito.Mock;
import org.mockito.runners.MockitoJUnitRunner;
import uk.gov.idam.account.messaging.events.AccountCreatedEvent;
import uk.gov.idam.organisation.messaging.events.OrganisationCreatedEvent;
import uk.gov.idam.service.mq.consumer.logging.TestAppender;
import uk.gov.moj.cpp.messaging.common.envelope.Envelope;
import uk.gov.moj.cpp.messaging.common.headers.HeaderMetadata;
import uk.gov.moj.cpp.messaging.common.marshalling.MarshallingService;
import uk.gov.moj.cpp.messaging.common.metadata.Metadata;

import javax.ws.rs.ProcessingException;
import javax.ws.rs.client.Client;
import javax.ws.rs.client.Entity;
import javax.ws.rs.core.Response;
import java.io.IOException;
import java.io.InputStream;
import java.time.ZonedDateTime;
import java.util.Optional;
import java.util.UUID;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.assertThat;
import static org.mockito.Matchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.hamcrest.CoreMatchers.containsString;

@RunWith(MockitoJUnitRunner.class)
@SuppressWarnings("PMD.TooManyStaticImports")
public class ApacheMqConsumerTest {
    private final static String TEST_EVENT_NAME = "organisation.test-event-name";
    private final static String ORG_EVENT_NAME = "identity.events.organisation-created";
    private final static String ACCOUNT_EVENT_NAME = "identity.events.account-created";
    private final static String ORG_ID = "org_id";
    private final static String ACCOUNT_ID = "account_id";

    @Mock
    private JerseyWebTarget target;
    @Mock
    private Client client;
    @Mock
    private Builder builder;
    @Mock
    private Response response;
    @Mock
    private MarshallingService marshallingService;
    @Mock
    private Metadata metadata;
    @Mock
    private Envelope<Metadata> envelope;

    private ApacheMqConsumer mqConsumer;
    private String genericMessage;

    @Before
    public void init() throws IOException {
        genericMessage = "{ \"message\" : \"Test Message\" }";
        mqConsumer = new ApacheMqConsumer(client, "http://localhost:8080", marshallingService);

        setUpClientMock();
    }

    private void setUpMarshalingServiceMock(String eventName, Optional<Object> event) throws IOException {
        when(marshallingService.unmarshal(any(HeaderMetadata.class), any(InputStream.class)))
                .thenReturn(envelope);
        when(marshallingService.unmarshal(any(String.class), any(String.class), any(String.class)))
                .thenReturn(envelope);
        when(envelope.getMetadata()).thenReturn(metadata);
        when(metadata.getName()).thenReturn(eventName);
        event.ifPresent(e -> when(envelope.getMessage()).thenReturn(e));
        when(metadata.getId()).thenReturn(UUID.randomUUID());
    }

    private void setUpClientMock() {
        when(client.target(Matchers.anyString())).thenReturn(target);
        when(target.request()).thenReturn(builder);
        when(builder.post(any(Entity.class))).thenReturn(response);
    }

    @After
    public void cleanup() {
        TestAppender.getEvents().clear();
        try {
            client.close();
        } finally {
            response.close();
        }
    }

    @Test
    public void testConsumeReturnsFalseWhenProcessingException() throws Exception {
        setUpMarshalingServiceMock(TEST_EVENT_NAME, Optional.empty());
        when(builder.post(any(Entity.class))).thenThrow(new ProcessingException("Error in POST"));

        assertFalse(mqConsumer.consume(genericMessage));
        assertEquals(1, TestAppender.getEvents().size());
        LoggingEvent logEvent = TestAppender.getEvents().get(0);
        assertThat(logEvent.getFormattedMessage(), containsString(TEST_EVENT_NAME));
        assertThat(logEvent.getFormattedMessage(), containsString(metadata.getId().toString()));
        assertThat(logEvent.getFormattedMessage(), containsString("cpp response: null"));
        assertThat(logEvent.getThrowableProxy().getMessage(), containsString("Error in POST"));
    }

    @Test
    public void testConsumeReturnsFalseWhenBadRequest() throws Exception {
        setUpMarshalingServiceMock(TEST_EVENT_NAME, Optional.empty());
        when(response.getStatus()).thenReturn(Response.Status.BAD_REQUEST.getStatusCode());
        when(response.getStatusInfo()).thenReturn(Response.Status.BAD_REQUEST);

        assertFalse(mqConsumer.consume(genericMessage));

        assertEquals(1, TestAppender.getEvents().size());
        LoggingEvent logEvent = TestAppender.getEvents().get(0);
        assertThat(logEvent.getFormattedMessage(), containsString(TEST_EVENT_NAME));
        assertThat(logEvent.getFormattedMessage(), containsString(metadata.getId().toString()));
        assertThat(logEvent.getFormattedMessage(), containsString("cpp response: 400"));
    }

    @Test
    public void testConsumeSuccess() throws Exception {
        setUpMarshalingServiceMock(TEST_EVENT_NAME, Optional.empty());
        when(response.getStatus()).thenReturn(Response.Status.OK.getStatusCode());
        when(response.getStatusInfo()).thenReturn(Response.Status.OK);

        assertTrue(mqConsumer.consume(genericMessage));

        assertEquals(1, TestAppender.getEvents().size());
        LoggingEvent logEvent = TestAppender.getEvents().get(0);
        assertThat(logEvent.getFormattedMessage(), containsString(TEST_EVENT_NAME));
        assertThat(logEvent.getFormattedMessage(), containsString(metadata.getId().toString()));
        assertThat(logEvent.getFormattedMessage(), containsString("cpp response: 200"));
    }

    @Test
    public void testConsumeOrgEventSuccess() throws Exception {
        OrganisationCreatedEvent organisationCreatedEvent = new OrganisationCreatedEvent();
        organisationCreatedEvent.setIdamOrganisationId(ORG_ID);
        organisationCreatedEvent.setTimeTriggered(ZonedDateTime.now());

        setUpMarshalingServiceMock(ORG_EVENT_NAME, Optional.of(organisationCreatedEvent));
        when(response.getStatus()).thenReturn(Response.Status.OK.getStatusCode());
        when(response.getStatusInfo()).thenReturn(Response.Status.OK);

        assertTrue(mqConsumer.consume(genericMessage));

        assertEquals(1, TestAppender.getEvents().size());
        LoggingEvent logEvent = TestAppender.getEvents().get(0);
        assertThat(logEvent.getFormattedMessage(), containsString(ORG_EVENT_NAME));
        assertThat(logEvent.getFormattedMessage(), containsString(metadata.getId().toString()));
        assertThat(logEvent.getFormattedMessage(), containsString(ORG_ID));
        assertThat(logEvent.getFormattedMessage(), containsString("cpp response: 200"));
    }

    @Test
    public void testConsumeAccountEventSuccess() throws Exception {
        AccountCreatedEvent accountCreatedEvent = new AccountCreatedEvent();
        accountCreatedEvent.setIdamId(ACCOUNT_ID);
        accountCreatedEvent.setTimeTriggered(ZonedDateTime.now());
        setUpMarshalingServiceMock(ACCOUNT_EVENT_NAME, Optional.of(accountCreatedEvent));
        when(response.getStatus()).thenReturn(Response.Status.OK.getStatusCode());
        when(response.getStatusInfo()).thenReturn(Response.Status.OK);

        assertTrue(mqConsumer.consume(genericMessage));

        assertEquals(1, TestAppender.getEvents().size());
        LoggingEvent logEvent = TestAppender.getEvents().get(0);
        assertThat(logEvent.getFormattedMessage(), containsString(ACCOUNT_EVENT_NAME));
        assertThat(logEvent.getFormattedMessage(), containsString(metadata.getId().toString()));
        assertThat(logEvent.getFormattedMessage(), containsString(ACCOUNT_ID));
        assertThat(logEvent.getFormattedMessage(), containsString("cpp response: 200"));
    }

    @Test
    public void testConsumeShouldAddContentTypeHeaderContainingEventName() throws Exception {
        setUpMarshalingServiceMock(TEST_EVENT_NAME, Optional.empty());
        when(response.getStatus()).thenReturn(Response.Status.OK.getStatusCode());
        when(response.getStatusInfo()).thenReturn(Response.Status.OK);

        mqConsumer.consume(genericMessage);

        ArgumentCaptor<Entity> entityCaptor = ArgumentCaptor.forClass(Entity.class);

        verify(builder).post(entityCaptor.capture());

        assertEquals("application/vnd." + TEST_EVENT_NAME + "+json", entityCaptor.getValue().getMediaType().toString());
    }

}