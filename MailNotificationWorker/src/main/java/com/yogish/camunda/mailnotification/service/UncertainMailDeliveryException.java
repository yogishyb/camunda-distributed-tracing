package com.yogish.camunda.mailnotification.service;

import org.springframework.mail.MailSendException;

/** SMTP submission may have succeeded; a new business send requires operator review. */
public final class UncertainMailDeliveryException extends MailSendException {
    public UncertainMailDeliveryException() {
        super("SMTP delivery outcome uncertain; verify before retrying");
    }
}
