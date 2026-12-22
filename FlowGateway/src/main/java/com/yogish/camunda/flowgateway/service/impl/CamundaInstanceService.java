package com.yogish.camunda.flowgateway.service.impl;

import com.yogish.camunda.common.model.MessageStartVariables;
import com.yogish.camunda.flowgateway.dto.response.InstanceStartResponseDto;
import com.yogish.camunda.flowgateway.dto.response.MessagePublishedResponse;
import com.yogish.camunda.flowgateway.service.CorrelateMessageCommand;
import com.yogish.camunda.flowgateway.service.InstanceService;
import com.yogish.camunda.flowgateway.service.StartInstanceCommand;
import com.yogish.camunda.flowgateway.workflow.WorkflowEngine;
import org.springframework.stereotype.Service;

/** Maps the legacy HTTP command and response contracts onto the runtime engine port. */
@Service
public class CamundaInstanceService implements InstanceService {
    private final WorkflowEngine engine;

    public CamundaInstanceService(WorkflowEngine engine) {
        this.engine = engine;
    }

    @Override
    public InstanceStartResponseDto startInstance(StartInstanceCommand request) {
        var result = engine.start(request.workflowName(), request.workflowVersion(), request.origin(),
                context -> new MessageStartVariables(request.incomingMessage(), context));
        return new InstanceStartResponseDto(Long.toString(result.instanceKey()),
                result.workflowName(), result.workflowVersion());
    }

    @Override
    public MessagePublishedResponse publishMessage(CorrelateMessageCommand command) {
        return response(engine.publishCallback(command));
    }

    @Override
    public MessagePublishedResponse publishStartMessage(CorrelateMessageCommand command) {
        return response(engine.publishStartMessage(command));
    }

    private static MessagePublishedResponse response(WorkflowEngine.MessageReceipt receipt) {
        return new MessagePublishedResponse(receipt.messageId(), Long.toString(receipt.messageKey()));
    }
}
