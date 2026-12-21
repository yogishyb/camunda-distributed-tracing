package com.yogish.camunda.flowgateway.inbound;

import io.camunda.client.CamundaClient;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.springframework.stereotype.Component;

/** Query the supported Camunda API rather than depending on Elasticsearch index layouts. */
@Component
class CamundaIngestionLookup {
    enum Kind { FOUND, NOT_FOUND, MULTIPLE, UNAVAILABLE }
    record Result(Kind kind, Long instanceKey, String detail, Integer version) {
        Result(Kind kind,Long instanceKey,String detail) { this(kind,instanceKey,detail,null); }
    }
    private final CamundaClient client;
    private final RecoveryLimits limits;
    CamundaIngestionLookup(CamundaClient client, RecoveryLimits limits) {
        this.client=client; this.limits=limits;
    }
    Result find(IngestionLedger.Entry e) {
        return find(e.id(),e.workflow(),e.version());
    }
    Result find(String id,String workflow,Integer version) {
        io.camunda.client.api.CamundaFuture<?> future=null;
        try {
            var request=client.newProcessInstanceSearchRequest()
                    .filter(f->{
                        f.variables(Map.of("flowIngestionId",id)).processDefinitionId(workflow);
                        if(version!=null) f.processDefinitionVersion(version);
                    }).page(p->p.limit(100)).send();
            future=request;
            var page=request.get(limits.searchTimeout,TimeUnit.MILLISECONDS);
            var keys=page.items().stream()
                    .filter(i->i.getParentProcessInstanceKey()==null || i.getParentProcessInstanceKey()<=0)
                    .map(i->i.getProcessInstanceKey()).distinct().toList();
            if(keys.size()>1 || page.items().size()>=100) return new Result(Kind.MULTIPLE,null,"Ambiguous engine search results");
            if(keys.isEmpty()) return new Result(Kind.NOT_FOUND,null,"No indexed root instance yet");
            if(keys.getFirst()==null || keys.getFirst()<=0) return new Result(Kind.UNAVAILABLE,null,"Invalid engine search result");
            Integer actualVersion=page.items().stream()
                    .filter(i->keys.getFirst().equals(i.getProcessInstanceKey()))
                    .map(i->i.getProcessDefinitionVersion()).filter(java.util.Objects::nonNull).findFirst().orElse(version);
            return new Result(Kind.FOUND,keys.getFirst(),null,actualVersion);
        } catch(InterruptedException ex) {
            if(future!=null) future.cancel(false);
            Thread.currentThread().interrupt();
            return new Result(Kind.UNAVAILABLE,null,"Engine lookup interrupted");
        } catch(Exception ex) {
            if(future!=null && !future.isDone()) future.cancel(false);
            return new Result(Kind.UNAVAILABLE,null,"Engine lookup unavailable");
        }
    }
}
