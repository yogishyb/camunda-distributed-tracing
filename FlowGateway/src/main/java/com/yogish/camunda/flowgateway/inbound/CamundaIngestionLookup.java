package com.yogish.camunda.flowgateway.inbound;

import io.camunda.client.CamundaClient;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.springframework.stereotype.Component;

/** Query the supported Camunda API rather than depending on Elasticsearch index layouts. */
@Component
class CamundaIngestionLookup {
    enum Kind { FOUND, NOT_FOUND, MULTIPLE, UNAVAILABLE }
    record Result(Kind kind, Long instanceKey, String detail) {}
    private final CamundaClient client;
    private final RecoveryLimits limits;
    CamundaIngestionLookup(CamundaClient client, RecoveryLimits limits) {
        this.client=client; this.limits=limits;
    }
    Result find(IngestionLedger.Entry e) {
        io.camunda.client.api.CamundaFuture<?> future=null;
        try {
            var request=client.newProcessInstanceSearchRequest()
                    .filter(f->{
                        f.variables(Map.of("flowIngestionId",e.id())).processDefinitionId(e.workflow());
                        if(e.version()!=null) f.processDefinitionVersion(e.version());
                    }).page(p->p.limit(100)).send();
            future=request;
            var page=request.get(limits.searchTimeout,TimeUnit.MILLISECONDS);
            var keys=page.items().stream()
                    .filter(i->i.getParentProcessInstanceKey()==null || i.getParentProcessInstanceKey()<=0)
                    .map(i->i.getProcessInstanceKey()).distinct().toList();
            if(keys.size()>1 || page.items().size()>=100) return new Result(Kind.MULTIPLE,null,"Ambiguous engine search results");
            if(keys.isEmpty()) return new Result(Kind.NOT_FOUND,null,"No indexed root instance yet");
            if(keys.getFirst()==null || keys.getFirst()<=0) return new Result(Kind.UNAVAILABLE,null,"Invalid engine search result");
            return new Result(Kind.FOUND,keys.getFirst(),null);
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
