package com.yogish.camunda.starterservice.inbound;

import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class ProfileUploadTest {
    @Test
    void activeOnlyAndPreservesLargeKeys() throws Exception {
        var store = mock(ProfileStore.class);
        var starter = mock(KafkaWorkflowStarter.class);
        var api = MockMvcBuilders.standaloneSetup(new ProfileUploadApi(store, mock(HttpProfiles.class), starter)).build();
        var active = new Profile(7, "claims", "local", "claims", "group", "CLAIM", 1, "claim", 3, true);
        var disabled = new Profile(7, "claims", "local", "claims", "group", "CLAIM", 1, "claim", 3, false);
        byte[] bytes = "C001".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        when(store.get(7)).thenReturn(disabled, active);
        when(starter.upload(active, bytes, "KAFKA")).thenReturn("90071992547409931");
        String path = "/api/inbound/profiles/7/upload";
        api.perform(multipart(path).file("payload", bytes)).andExpect(status().isConflict());
        verifyNoInteractions(starter);
        api.perform(multipart(path).file("payload", bytes)).andExpect(status().isOk())
                .andExpect(jsonPath("$.instanceId").value("90071992547409931"));
    }
}
