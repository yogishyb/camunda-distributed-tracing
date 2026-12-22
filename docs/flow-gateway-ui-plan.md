# Flow Gateway UI redesign plan

**Status** — The first release uses a **collapsible left sidebar**. The dashboard and advanced settings remain planned.

**First release** — Deliver the navigation and Connections screen together using live Gateway data. Operators should be able to find a connection, see its state, start or stop it, and investigate its activity without losing their place in the list.

## Navigation

Group routes under Workspace, Monitoring and Tools. Highlight the current route in blue. Let users collapse the sidebar to labelled icons with tooltips and remember that choice in the browser. On narrow screens, use a menu button to open a temporary drawer.

| Sidebar | Destinations | Purpose |
| --- | --- | --- |
| Overview | Dashboard | Check activity, connection health and outstanding work |
| Connections | All connections, Kafka, HTTP | Find, create and operate inbound connections |
| Messages | Message definitions | Inspect versions, descriptions and sample JSON |
| Instances | Workflow history | Find a workflow instance and open its trace |
| Monitoring | Ingestion ledger, Failures, Manual review, HTTP idempotency | Investigate delivery outcomes and resolve eligible records |
| Tools | Kafka Admin, Legacy console | Open the configured Kafka administration URL or upload a payload in the legacy console |
| Settings | Infrastructure, Recovery policies, Preferences | Inspect runtime configuration and manage supported settings |

Open **Connections** by default until Overview has real data. Add menu destinations as they become usable. Keep a link to the legacy console until the new screens cover its workflows.

## Connections

The example rows below illustrate the layout. Use the existing Kafka and HTTP APIs for the live table.

```text
Connections                                           + New connection ▾
All   Kafka   HTTP

[ Search by name, source or workflow ]   Status ▾   Workflow ▾   Refresh

Name              Type    Source        Workflow       Status            Actions
Payment intake    Kafka   payment.in    PaymentFlow    Listening here       ⋮
Claim request     HTTP    /claims       ClaimFlow      Active               ⋮
Settlement        HTTP    /settlement   SettleFlow     Inactive             ⋮
```

- Show counts by transport. Preserve search, filters and page position when returning from a detail page.
- Open a dedicated page when a user selects a connection name. Use horizontal tabs for **Overview**, **Configuration**, **Instances**, **Ingestion history**, **Failures** and **Recovery policy**. Show only applicable tabs for each transport.
- Identify a connection by transport and profile ID. Kafka and HTTP profiles can share a numeric ID.
- Keep Kafka listener state local to the receiving pod. Label actions **Start on this pod** and **Stop on this pod**. Explain a wrong-pod conflict and refresh the row after a state change. Use **Activate** and **Deactivate** for HTTP.
- Let users select Kafka or HTTP from **New connection**. Reuse the existing forms, validate inputs inline and explain that new profiles start inactive. Offer a link to create a message definition when none exists.
- Add **Simulate** to connection details with editable text and file picker / drag and drop. Simulation works while a connection is inactive. Direct profiles submit UTF-8 text through the simulation route; HTTP message-start profiles publish a text message with a correlation key. State that direct tests create real workflow instances, Kafka profile tests bypass the broker, payloads are limited to 256 KiB, and callback profiles need an existing workflow instance.

## Overview

```text
Overview                                      Last 24 hours ▾   Refresh
┌────────────────┬────────────────┬────────────────┬──────────────────┐
│ Connections    │ Processed      │ Failed         │ Needs review     │
└────────────────┴────────────────┴────────────────┴──────────────────┘
┌───────────────────────────────────────┬────────────────────────────┐
│ Message throughput over time          │ Kafka and HTTP health      │
└───────────────────────────────────────┴────────────────────────────┘
Recent activity                                              View all
Connection      Type      Workflow      Outcome      Time      Inspect
```

Make summary counts open the corresponding filtered lists. Label the time range, last refresh and scope of each metric. Distinguish a Gateway acceptance from workflow completion. Show unavailable data explicitly so a failed metrics request cannot appear as zero failures.

## Visual design

| Element | Direction |
| --- | --- |
| Colours | Navy header, white surfaces, light grey `#F5F7FA` page background and blue `#2563EB` actions |
| Typography and icons | Inter with a system fallback, consistent outlined icons and readable identifiers |
| Tables | Compact rows, subtle dividers, sticky column headings and keyboard-accessible actions |
| Status | Coloured dots paired with text labels and visible keyboard focus |
| Forms and feedback | Structured dialogs or temporary panels, inline errors, success notifications and clear loading, empty and retry states |
| Theme | Start with light mode. Consider dark mode after the core workflows are complete. |

## Delivery checklist

| Phase | Priority | Deliverable |
| --- | --- | --- |
| 1. Foundation | P0 | Collapsible sidebar, theme, bookmarkable routes, reusable tables, dialogs, status labels and notifications |
| 2. Connections | P0 | Unified list, search, filters, creation, state changes and connection details |
| 3. Messages | P0 | Searchable definitions, version display, JSON editor, validation and creation |
| 4. Instances | P0 | Per-connection history, connection simulation, Camunda Operate and Jaeger links |
| 5. Monitoring | P1 | Ledger, receipt details, failure investigation, manual review and HTTP idempotency lookup |
| 6. Dashboard | P1 | Time-range summaries, throughput chart, connection health and recent activity |
| 7. Settings | P2 | Recovery policy editor with server limits, infrastructure information and preferences |

## Implementation and API boundaries

Keep React, TypeScript, Material UI and TanStack Query. Introduce React Router for bookmarkable screens. Resolve API paths from `/ui/config` under the host context. Verify that direct links survive reloads under the default and a custom context path.

Legacy-console investigation links are available in connection details and instance history: profile Jaeger searches use profile tags, instance Jaeger searches add the process key and time window, and instance keys open Operate. A successful direct simulation also links to its new Operate instance.

```text
FlowUI/src/
  core/
    api/
    theme/
    layout/         Sidebar
    components/     DataTable, StatusBadge, MetricCard, JsonEditor
  applications/
    gateway/
      Gateway.tsx
      overview/     connections/     messages/
      instances/    monitoring/      settings/
    studio/
```

Share only the components that also serve Studio. Keep Gateway navigation, runtime data and actions inside the Gateway application.

| Available now | Further backend work |
| --- | --- |
| Kafka and HTTP profile lists, creation, activation, metadata and message definitions | Add server-side search and pagination if list volume requires them |
| Per-profile instance history, uploads, ingestion records and receipts | Cross-profile history, global activity feed and a complete review queue need aggregate queries |
| Per-profile recovery policies, resolution and HTTP idempotency lookup | Define global counts, time windows and a query source for throughput trends before building dashboard charts |

Use the [recovery API rules](../FlowGateway/docs/recovery-operations.md) for resolution. Require a reason and a verified instance key for confirmation. Never resend automatically after an uncertain outcome. Warn before a payload submission that starts a real workflow. Keep ledger cursors opaque and preserve large identifiers as strings. See [HTTP idempotency](../FlowGateway/docs/http-idempotency.md) and [operational metrics](../FlowGateway/docs/operational-metrics.md).

## Acceptance checks

- [ ] Navigate by keyboard, open menus and use the connection table on desktop and narrow screens.
- [ ] Create Kafka and HTTP connections, filter the list and verify the displayed state after each action.
- [ ] Verify loading, empty results, validation errors, network errors and wrong-pod conflicts.
- [ ] Reload a bookmarked connection and return to the same filtered list under two servlet context paths.
- [ ] Inspect a failure, page through receipts or records where supported, and verify that an unknown outcome cannot trigger a duplicate send.
- [ ] Compare dashboard results with the source metrics for the selected period.
- [ ] Run the packaged Gateway and Studio smoke tests and verify legacy console access before retiring any existing screen.
