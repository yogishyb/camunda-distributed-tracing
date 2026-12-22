package com.yogish.camunda.flowgateway.inbound;

import com.yogish.camunda.flowgateway.workflow.WorkflowEngine;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class ProfileUploadTest {
    @Test
    void activeOnlyAndPreservesLargeKeys() throws Exception {
        var store = mock(ProfileStore.class);
        var dispatcher = mock(RuntimeDispatcher.class);
        var http = mock(HttpProfiles.class);
        var api = MockMvcBuilders.standaloneSetup(new ProfileUploadApi(new RuntimeProfileResolver(store, http), dispatcher)).build();
        var active = new Profile(7, "claims", "local", "claims", "group", "CLAIM", 1, "claim", 3, true);
        var disabled = new Profile(7, "claims", "local", "claims", "group", "CLAIM", 1, "claim", 3, false);
        byte[] bytes = "C001".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        when(store.get(7)).thenReturn(disabled, active);
        when(dispatcher.start(eq(RuntimeProfileResolver.toRuntime(active)), argThat(m -> m.payload().equals("C001")
                && m.source() == InboundEnvelope.Source.MANUAL), eq(false)))
                .thenReturn(new WorkflowEngine.StartResult(90071992547409931L, "claim", 3));
        String path = "/api/inbound/profiles/7/upload";
        api.perform(multipart(path).file("payload", bytes)).andExpect(status().isConflict());
        verifyNoInteractions(dispatcher);
        api.perform(multipart(path).file("payload", bytes)).andExpect(status().isOk())
                .andExpect(jsonPath("$.instanceId").value("90071992547409931"));
        verify(dispatcher).start(eq(RuntimeProfileResolver.toRuntime(active)), any(InboundEnvelope.class), eq(false));
    }

    @Test
    void httpUploadUsesHttpIdentityAndRejectsMessageProfiles() throws Exception {
        var store = mock(ProfileStore.class);
        var http = mock(HttpProfiles.class);
        var dispatcher = mock(RuntimeDispatcher.class);
        var upload = new HttpProfiles.Route(7, "claims", HttpProfiles.Mode.DIRECT, "CLAIM", 2, "claim", null, true);
        var callback = new HttpProfiles.Route(8, "callback", HttpProfiles.Mode.CALLBACK, "CLAIM", 2, null, null, true);
        when(http.get(7)).thenReturn(upload);
        when(http.get(8)).thenReturn(callback);
        when(dispatcher.start(eq(RuntimeProfileResolver.toRuntime(upload)), any(), eq(false)))
                .thenReturn(new WorkflowEngine.StartResult(17L, "claim", 1));
        var mvc = MockMvcBuilders.standaloneSetup(new ProfileUploadApi(new RuntimeProfileResolver(store, http), dispatcher)).build();
        mvc.perform(multipart("/api/inbound/http/7/upload").file("payload", "{}".getBytes()))
                .andExpect(status().isOk()).andExpect(jsonPath("$.instanceId").value("17"));
        mvc.perform(multipart("/api/inbound/http/8/upload").file("payload", "{}".getBytes()))
                .andExpect(status().isConflict());
        verifyNoInteractions(store);
        verify(dispatcher).start(eq(RuntimeProfileResolver.toRuntime(upload)),
                argThat(m -> m.source() == InboundEnvelope.Source.MANUAL && m.sourceMetadata() == null), eq(false));
        verifyNoMoreInteractions(dispatcher);
    }
}
