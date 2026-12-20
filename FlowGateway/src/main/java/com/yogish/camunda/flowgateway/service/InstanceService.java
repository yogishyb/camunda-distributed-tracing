package com.yogish.camunda.flowgateway.service;

import com.yogish.camunda.flowgateway.dto.response.InstanceStartResponseDto;
import com.yogish.camunda.flowgateway.dto.response.MessagePublishedResponse;

public interface InstanceService {
    InstanceStartResponseDto startInstance(StartInstanceCommand command);
    MessagePublishedResponse publishStartMessage(CorrelateMessageCommand command);
    MessagePublishedResponse publishMessage(CorrelateMessageCommand command);
}
