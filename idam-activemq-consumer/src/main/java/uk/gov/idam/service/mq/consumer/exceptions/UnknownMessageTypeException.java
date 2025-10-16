package uk.gov.idam.service.mq.consumer.exceptions;

import uk.gov.idam.core.exception.IdamException;

public class UnknownMessageTypeException extends IdamException{

    public UnknownMessageTypeException(String message) {
        super(message);
    }

    public UnknownMessageTypeException(String message, Throwable cause) {
        super(message, cause);
    }
}
