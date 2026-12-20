# Docker networking, loopback and port mapping (macOS)

## The essential distinction

- `127.0.0.1` is **this machine/container's IPv4 loopback**; it never points to a different computer.
- `localhost` is a **hostname**, normally resolving to `127.0.0.1` and/or IPv6 `::1`. Resolution order varies.
- `127.0.0.2` is also in the reserved IPv4 loopback range `127.0.0.0/8`, though `127.0.0.1` is the conventional choice.
- `0.0.0.0` is the **unspecified IPv4 address**. When a service *listens* on `0.0.0.0:8080`, it accepts connections on all of that network namespace's IPv4 interfaces. It is not a normal remote destination URL; connect to a concrete IP or hostname.
- `::1` is IPv6 loopback. `::` is the IPv6 unspecified bind address.
- `host.docker.internal` is a Docker Desktop hostname for reaching the **Mac host from a container**.
- `camunda`, `elasticsearch`, and `otel-collector` are Compose DNS service names used **between containers on the same Compose network**.

Each container has its own network namespace on the Docker Linux VM. Thus, **`localhost` inside one container means that container**, not your Mac and not another container. On macOS Docker Desktop uses a VM/network forwarding layer; container IP addresses are not generally directly reachable from macOS.

## Read a Compose port mapping

In [this project's Compose file](../Infrastructure/docker-compose.yml):

```yaml
camunda:
  ports:
    - "127.0.0.1:26500:26500"
    - "127.0.0.1:8088:8080"
    - "127.0.0.1:9600:9600"
```

Format: `HOST_IP:HOST_PORT:CONTAINER_PORT`.

For `127.0.0.1:8088:8080`, browser traffic to **`http://127.0.0.1:8088` on the Mac** is forwarded to the Camunda container's port **8080**. It is intentionally unavailable from other machines via the Mac's LAN address.

Compare these:

```yaml
ports:
  - "127.0.0.1:8088:8080" # Mac loopback only
  - "0.0.0.0:8088:8080"   # Explicitly all host IPv4 interfaces
  - "8088:8080"           # No host IP; normally published on all interfaces
```

These three lines are **alternatives**, not ports to declare together. Publishing a container port does not change the interface the **application listens on inside the container**. The application generally must listen on the container's non-loopback interface (often by binding `0.0.0.0`) for publishing to work.

## Why the OTel Collector uses `0.0.0.0`

The checked-in [Collector config](../Infrastructure/otel-collector-config.yml) contains:

```yaml
receivers:
  otlp:
    protocols:
      grpc:
        endpoint: 0.0.0.0:4317
      http:
        endpoint: 0.0.0.0:4318
```

This configures **the process inside the container** to listen on its IPv4 interfaces. It is **not** saying clients should send telemetry to `http://0.0.0.0:4318`. Clients running on the Mac send to `localhost:4318`; clients on the Compose network use `otel-collector:4318`.

## Who calls what?

| Client location | Destination | Correct address | Host port publication needed? |
| --- | --- | --- | --- |
| Browser on Mac | Camunda UI | `http://127.0.0.1:8088` | Yes |
| Java app on Mac | Collector OTLP HTTP | `http://localhost:4318/v1/traces` | Yes |
| Java app in Compose | Collector OTLP HTTP | `http://otel-collector:4318/v1/traces` | No |
| Collector in Compose | Jaeger OTLP gRPC | `jaeger:4317` | No |
| Jaeger in Compose | Elasticsearch | `http://elasticsearch:9200` | No |
| Camunda in Compose | Elasticsearch | `http://elasticsearch:9200` | No |
| Container in Compose | HTTP service running on Mac | `http://host.docker.internal:PORT` | No Docker publish needed for host service; host service must accept connection |

The same service can have **different host and container ports**. Camunda's external HTTP port is **8088**, whereas a container on the Compose network addresses it as `http://camunda:8080`.

## Find loopback and listening IPs on macOS

```bash
# macOS loopback interface and IPv4/IPv6 addresses
ifconfig lo0
ifconfig lo0 | grep -E 'inet |inet6 '

# Which addresses does localhost resolve to?
dscacheutil -q host -a name localhost
ping -c 1 127.0.0.1

# List TCP listening sockets and inspect a specific port
lsof -nP -iTCP -sTCP:LISTEN
lsof -nP -iTCP:8088 -sTCP:LISTEN

# See host-side published ports and corresponding service
docker compose -f Infrastructure/docker-compose.yml ps
docker compose -f Infrastructure/docker-compose.yml port camunda 8080

# Inspect Compose network and its attached containers
docker network ls
docker network inspect camunda-distributed-tracing_default

# Test an HTTP endpoint and see the actual connection/workerOutputData
curl -v http://127.0.0.1:8088/
curl -v http://localhost:9200/
```

**Troubleshooting tip:** `curl http://0.0.0.0:8088` can behave inconsistently across operating systems and tools. Do not use it as your connectivity check. Use `127.0.0.1` for local loopback or a real host LAN IP for access from another machine.

## Network diagram

```text
macOS browser         Docker Desktop port forward      Camunda container
127.0.0.1:8088  ------------------------------------->  :8080

Spring Boot on Mac     Docker Desktop port forward      Collector container
localhost:4318  ------------------------------------->  :4318 (bind 0.0.0.0)

Collector container        Compose internal DNS         Jaeger container
jaeger:4317      ------------------------------------->  :4317

Jaeger container           Compose internal DNS         Elasticsearch container
elasticsearch:9200  ---------------------------------->  :9200
```
