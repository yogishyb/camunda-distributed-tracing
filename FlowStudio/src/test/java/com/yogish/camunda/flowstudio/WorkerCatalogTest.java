package com.yogish.camunda.flowstudio;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.web.servlet.MockMvc;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
class WorkerCatalogTest {
    @Autowired MockMvc mvc;
    @Test void returnsConfiguredWorkers() throws Exception {
        mvc.perform(get("/flow-studio/api/workers").contextPath("/flow-studio"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$[0].jobType").value("data-transformer"))
            .andExpect(jsonPath("$[1].jobType").value("data-validator"))
            .andExpect(jsonPath("$[2].jobType").value("mail-notification"));
    }
    @Test void rejectsDuplicateTypes() {
        var worker = new WorkerCatalogProperties.Worker("test", "Test", "");
        assertThrows(IllegalArgumentException.class, () -> new WorkerCatalogProperties(List.of(worker, worker)));
    }
    @Test void rejectsBlankType() {
        assertThrows(IllegalArgumentException.class, () -> new WorkerCatalogProperties.Worker(" ", "Test", ""));
    }
}
