package com.yogish.camunda.flowgateway.workflow;

import com.yogish.camunda.common.model.WorkflowContext;
import com.yogish.camunda.common.model.WorkflowContext.Origin;
import com.yogish.camunda.flowgateway.service.CorrelateMessageCommand;
import java.util.function.Function;

/** Runtime command boundary; no Camunda client types leak into callers. */
public interface WorkflowEngine {
    record StartResult(long instanceKey, String workflowName, int workflowVersion) {}
    record MessageReceipt(String messageId, long messageKey) {}

    StartResult start(String workflow, String version, Origin origin,
                      Function<WorkflowContext, ?> variables);

    MessageReceipt publishCallback(CorrelateMessageCommand command);
    MessageReceipt publishStartMessage(CorrelateMessageCommand command);
}
