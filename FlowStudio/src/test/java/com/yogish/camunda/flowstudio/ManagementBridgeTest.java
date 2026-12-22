package com.yogish.camunda.flowstudio;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class ManagementBridgeTest {
    @Test void managementBridgeRejectsMissingOrPublicBindAddress() {
        for (String address : new String[] {"", "0.0.0.0", "192.0.2.1"})
            assertThrows(IllegalArgumentException.class, () -> new ManagementBridge("http://127.0.0.1:8093/flow-manager",address));
    }

    @Test void forwardsOnlyFixedManagerPathsAndPreservesStatus() throws Exception {
        HttpServer server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
        var seen=new AtomicReference<String>();
        server.createContext("/", exchange -> {
            seen.set(exchange.getRequestURI().toString());
            byte[] data="[]".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type","application/json");
            exchange.sendResponseHeaders(200,data.length);
            try(var out=exchange.getResponseBody()){out.write(data);}
        });
        server.start();
        try {
            var bridge=new ManagementBridge("http://127.0.0.1:"+server.getAddress().getPort()+"/flow-manager","127.0.0.1");
            assertEquals(200,bridge.artifacts(0).getStatusCode().value());
            assertEquals("/flow-manager/api/design/artifacts?offset=0",seen.get());
            assertEquals(200,bridge.releases(100).getStatusCode().value());
            assertEquals("/flow-manager/api/deployments?offset=100",seen.get());
        } finally {server.stop(0);}
    }
}
