package com.yogish.camunda.flowgateway.inbound;

import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class ConnectorCatalogApiTest {
    private final MockMvc mvc = MockMvcBuilders.standaloneSetup(new ConnectorCatalogApi()).build();

    @Test
    void catalogListsOnlySupportedRuntimeProviders() throws Exception {
        mvc.perform(get("/api/inbound/connectors"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(2))
                .andExpect(jsonPath("$[0].id").value("kafka"))
                .andExpect(jsonPath("$[1].id").value("http"));
        mvc.perform(get("/api/inbound/connectors/ibm-mq/schema"))
                .andExpect(status().isNotFound());
    }

    @Test
    void kafkaSchemaPreservesExistingDiscoveryAndConcurrencyRules() throws Exception {
        mvc.perform(get("/api/inbound/connectors/kafka/schema"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.createPath").value("profiles"))
                .andExpect(jsonPath("$.fields[0].source").value("KAFKA_CLUSTERS"))
                .andExpect(jsonPath("$.fields[1].source").value("KAFKA_TOPICS"))
                .andExpect(jsonPath("$.fields[1].dependsOn").value("cluster"))
                .andExpect(jsonPath("$.fields[2].source").value("KAFKA_GROUPS"))
                .andExpect(jsonPath("$.fields[3].defaultValue").value("1"))
                .andExpect(jsonPath("$.fields[3].min").value(1))
                .andExpect(jsonPath("$.fields[3].max").value(64));
    }

    @Test
    void httpSchemaExposesOnlySupportedActionsAndRequiresWorkflowForDirectStart() throws Exception {
        mvc.perform(get("/api/inbound/connectors/http/schema"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.createPath").value("http"))
                .andExpect(jsonPath("$.workflowRequiredWhen.field").value("mode"))
                .andExpect(jsonPath("$.workflowRequiredWhen.value").value("DIRECT"))
                .andExpect(jsonPath("$.fields[0].defaultValue").value("DIRECT"))
                .andExpect(jsonPath("$.fields[0].options[1].value").value("MESSAGE_START"))
                .andExpect(jsonPath("$.fields[0].options[2].value").value("CALLBACK"));
    }
}
