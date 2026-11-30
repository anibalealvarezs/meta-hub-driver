# Meta Leads (`facebook_leads`) — Documentation & Handoff Index

Quick-reference index of all strategic, architectural, and technical Markdown files required to implement, test, and deploy the Meta Leads channel across the APIs Hub SaaS hierarchy.

---

## 1. Meta Leads Strategy & Blueprint (Primary)
- `d:\laragon\www\meta-hub-driver\docs\meta-leads-compliance-and-architecture-strategy.md` — App Review framing, 90-day `created_time`-anchored PII scrub, Meta-only vs. multi-channel parent `Customer` rules, explicit deletion unlinking, daily polling only (no `leadgen` webhooks), and Public API/MCP redaction.
- `d:\laragon\www\apis-hub\docs\facebook-leads-analysis-and-implementation-plan.md` — Mandatory Phase 0 domain analysis and 5-stage implementation blueprint (SDK → Driver → Orchestrator → Facade → Testing).

## 2. Global Context & Driver Playbook
- `d:\laragon\www\_shared\AGENTS.md` — Master agent protocols and package memory routing.
- `d:\laragon\www\_shared\data\CONTEXT.md` — Whole APIs Hub SaaS architecture context.
- `d:\laragon\www\_shared\skills\hub-driver-implementation.md` — Official APIs Hub driver discovery, analysis, and 5-stage implementation playbook.

## 3. Package-Local Rules & Memories (In Dependency Order)
- **SDK (`facebook-graph-api`):**
  - `d:\laragon\www\facebook-graph-api\AGENTS.md`
  - `d:\laragon\www\facebook-graph-api\MEMORY.md`
- **Driver (`meta-hub-driver`):**
  - `d:\laragon\www\meta-hub-driver\AGENTS.md`
  - `d:\laragon\www\meta-hub-driver\MEMORY.md`
  - `d:\laragon\www\meta-hub-driver\docs\surface-manifest.md`
- **Orchestrator (`apis-hub`):**
  - `d:\laragon\www\apis-hub\AGENTS.md`
  - `d:\laragon\www\apis-hub\MEMORY.md`
- **Facade (`apis-hub-facade`):**
  - `d:\laragon\www\apis-hub-facade\AGENTS.md`
  - `d:\laragon\www\apis-hub-facade\MEMORY.md`

## 4. Supporting Technical Contracts (Catalog & Analytics)
- `d:\laragon\www\apis-hub-facade\docs\catalog-read-foundation.md` — Shared Catalog read contract, `CatalogScopeResolver`, Asset Group sandboxing, and `view_customer_pii` guard.
- `d:\laragon\www\apis-hub-facade\docs\channel-analytics-index.md` — `ChannelAnalyticsCatalog` conventions for Data Explorer, widgets, and aggregation trees.
