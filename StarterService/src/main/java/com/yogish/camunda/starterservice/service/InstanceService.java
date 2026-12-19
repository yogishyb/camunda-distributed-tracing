package com.yogish.camunda.starterservice.service;

import com.yogish.camunda.starterservice.dto.response.InstanceStartResponseDto;
import com.yogish.camunda.starterservice.dto.response.MessagePublishedResponse;

public interface InstanceService {
    InstanceStartResponseDto startInstance(StartInstanceCommand command);
    MessagePublishedResponse publishStartMessage(CorrelateMessageCommand command);
    MessagePublishedResponse publishMessage(CorrelateMessageCommand command);
}
