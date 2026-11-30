# Meta Leads (`facebook_leads`) — Architecture, PII Compliance & App Review Strategy

> **Scope:** Cross-package strategy covering `meta-hub-driver` (Normalization), `apis-hub` (Orchestration / Persistence / API / MCP), and `apis-hub-facade` (UI / OAuth / Asset Groups / Webhooks / App Review).
> **Objective:** Deliver maximum analytical value in APIs Hub—both **aggregated attribution metrics** and **individual cross-channel customer journeys**—while strictly complying with Meta's `leads_retrieval` policies and App Review requirements.

---

## 1. Strategic Positioning & App Review Framing

Meta routinely rejects `leads_retrieval` applications that appear to be raw data pipes, middleware, or unauthorized CRM replacements. APIs Hub's architecture and App Review narrative must align on four pillars:

1. **First-Party Analytics Workspace (Not a Data Pipe):**
   - Present APIs Hub strictly as a self-contained marketing performance and campaign attribution workspace where the business owner or authorized agency logs in to evaluate lead quality and conversion performance alongside ad spend.
   - Keep headless APIs, Looker Studio / external BI connectors, and MCP server capabilities **completely out** of the App Review narrative and screencast.
   - Technically enforce this boundary: **block or redact raw Meta lead PII** from the Public Read API and Tenant MCP Server (expose only aggregated metrics and non-PII attribution IDs).

2. **Tenant Isolation & Asset-Group Sandboxing:**
   - Leverage APIs Hub's physical/logical isolation: each project runs in its own dedicated tenant container and database with zero cross-tenant data pooling.
   - Highlight Asset Group sandboxing (`CatalogScopeResolver` / `CollaboratorAssetAccessService`): connected Facebook Pages and Ad Accounts are strictly scoped per workspace/Asset Group, following the user-level permissions granted in Meta Business Manager.
   - Gate all raw lead PII views behind the explicit `view_customer_pii` permission inside the authenticated Facade UI.

3. **Direct Ad-Spend Attribution (Not CRM Replacement):**
   - Anchor the product experience and screencast to `leads_retrieval` working alongside `ads_read` / `ads_management`.
   - Solve a concrete reporting blind spot: matching actual Lead Ad form submissions (`lead_id`, `form_id`, `ad_id`, `adset_id`, `campaign_id`) back to ad spend so advertisers can verify lead quality and calculate real **Cost Per Lead (CPL)** and **Cost Per Qualified Lead (CPQL)** inside APIs Hub.
   - Frame any raw lead detail view as an **attribution & quality verification drill-down** for authorized Page admins—never as a contact management, outreach, or CRM tool.

4. **Strict PII Minimization & 90-Day Retention:**
   - Separate permanent non-PII attribution/metrics from ephemeral raw Meta lead PII.
   - Enforce an automated 90-day retention window anchored to Meta's immutable `created_time`, plus working Meta **Data Deletion** and **Deauthorize** callbacks.

---

## 2. Sync Architecture: Entity Sync + Metrics Sync

The `facebook_leads` channel should operate with **both** an Entity Sync job and a Metrics Sync/Aggregation job:

| Sync Job | Cadence | What It Stores | Retention | Consumers |
| :--- | :--- | :--- | :--- | :--- |
| **Entity Sync** | Daily / Incremental | Pages → Leadgen Forms → Leads as `ChanneledCustomer` records (`lead_id`, `form_id`, `page_id`, `campaign_id`, `adset_id`, `ad_id`, `created_time`, `pii_expires_at`, raw PII fields). Immediately matched to parent `Customer` via email. | Attribution shell: **Permanent**. Raw Meta PII: **≤ 90 days**. | Facade Catalog / Customer Journey UI (behind `view_customer_pii`). |
| **Metrics Sync / Aggregation** | Daily | Zero-PII daily metric rows (e.g., `leads_submitted`) grouped by `date`, `page_id`, `form_id`, `campaign_id`, `adset_id`, `ad_id`. | **Permanent** | Data Explorer, Custom Dashboards, CPL/CPQL KPIs, Public Read API, Tenant MCP Server. |

---

## 3. Data Lifecycle & The 90-Day PII Retention Model

### 3.1 Immutable Expiration Anchor
- Meta's Graph API automatically stops returning Lead Ads data **90 days after `lead.created_time`**.
- `pii_expires_at` **must** be anchored to `lead.created_time + 90 days`—**never** `synced_at` or `updated_at`.
- Daily re-syncs are idempotent and **never extend** `pii_expires_at`.
- Once a record has been scrubbed (`pii_scrubbed_at IS NOT NULL`), sync/replay logic must treat its PII as permanently locked/redacted so a backfill can never re-hydrate it.

### 3.2 Handling Parent `Customer` Records (`customers.email`)
In APIs Hub, the parent `Customer` entity retains `email` as the unique cross-channel matching key. When a `facebook_leads` record reaches `pii_expires_at <= now()`, the daily **PII Scrub Job** handles the two ownership cases differently:

#### Case A: Meta-Only Customer (No Other Channel Matched Within 90 Days)
- Meta is the **sole source** of the email on the parent `Customer` record.
- **Action at Day 90:**
  1. Scrub all PII on the `facebook_leads` `ChanneledCustomer` record (clear name, phone, raw `field_data`; revert email to `{leadId}@leads.facebook.com`; set `pii_scrubbed_at`).
  2. Anonymize the parent `Customer.email` using a customer-scoped unique placeholder: `anonymized-{customerId}@leads.facebook.com` (prevents unique-key collisions if one customer submitted multiple Meta forms before Day 90).
- **Downstream effect:** If that person later converts in Shopify or Mailchimp on Day 120, a **new** parent `Customer` record is created with their real email. APIs Hub has a clean **90-day attribution window** to establish a cross-channel relationship; if none occurs, zero Meta PII is retained to retroactively track them.

#### Case B: Multi-Channel Customer (Matched to Shopify, Mailchimp, Klaviyo, etc. Within 90 Days)
- Another first-party channel owned by the merchant also owns that email on the parent `Customer` record.
- **Action at Day 90:**
  1. Scrub all Meta-sourced PII on the `facebook_leads` `ChanneledCustomer` record (clear name, phone, raw `field_data`; revert email to `{leadId}@leads.facebook.com`; set `pii_scrubbed_at`).
  2. **Preserve** the parent `Customer.email` (owned by the non-Meta first-party channel) and preserve the `customer_id` attribution link.
- **Downstream effect:** Zero Meta-sourced raw lead PII survives past 90 days, while the merchant retains first-party attribution (*"Shopify Customer → originally acquired via Meta Campaign X / Ad Y on Date Z"*).

### 3.3 Explicit Data Deletion Requests (Meta Callback / GDPR Erasure)
Explicit deletion requests require stricter handling than routine 90-day expiration:
- **Meta User Data Deletion Callback:** Triggered when a Facebook user removes the app in Facebook Settings and requests data deletion (Meta POSTs a `signed_request` with their App-Scoped User ID `user_id`).
  - Delete the user's Meta OAuth tokens, Meta profile info, and any Meta-sourced PII tied solely to their Meta connection/Pages. Return Meta's required JSON payload (`url` + `confirmation_code`).
  - Do **not** delete the merchant's unrelated Shopify, Google, or Mailchimp data.
- **Individual Lead / Customer Erasure (GDPR / CCPA):**
  - Scrub all PII on the `facebook_leads` `ChanneledCustomer`.
  - If the parent `Customer` is **Meta-only**, anonymize the parent `Customer` as well.
  - If the parent `Customer` is **shared with other channels**, **sever the link** (detach or delete the `facebook_leads` `ChanneledCustomer` row) so there is zero residual re-identification link to the deleted Meta lead.
  - **Aggregated daily metrics** (anonymous counts per campaign/ad/form/date) remain untouched.

---

## 4. Surface-by-Surface Exposure Rules

| Surface | `facebook_leads` Exposure | Guardrails |
| :--- | :--- | :--- |
| **Data Explorer & Custom Dashboards** | Aggregated lead counts, CPL, CPQL, form/campaign/adset/ad breakdowns. | Zero PII; backed by permanent daily metrics. |
| **Facade Catalog / Customer Journey** | Attribution timeline + raw Meta lead fields **only** within the 90-day window. | Authenticated only; enforced by Asset Group scope + `view_customer_pii`. |
| **Public / Shared Dashboards** | Aggregated metrics only. | Zero PII; no Catalog detail links. |
| **Public Read API & Tenant MCP Server** | Aggregated lead metrics, attribution IDs, and anonymized journey touchpoints. | **Raw Meta lead PII blocked/redacted by default.** |

---

## 5. Remaining Gaps to Audit & Resolve Before Deployment / App Review

Before submitting `leads_retrieval` for Meta App Review, verify and close these specific architectural/compliance gaps:

1. **Meta Webhook & Callback Endpoints in `apis-hub-facade`:**
   - Confirm whether **Data Deletion Callback** (with `signed_request` HMAC-SHA256 verification, status URL, and confirmation code) and **Deauthorize Callback** are implemented and wired to trigger tenant-scoped Meta PII scrubbing.
2. **Daily Polling Only (No `leadgen` Webhooks):**
   - Explicitly **do not** implement `leadgen` Page webhooks and **do not** request `pages_manage_metadata`. APIs Hub is an analytics & attribution platform, not a real-time CRM.
3. **Exact OAuth Scope Bundle:**
   - Add only **`leads_retrieval`** and **`pages_manage_ads`** alongside the existing scopes in `apis-hub-facade/config/services.php` (`pages_show_list`, `pages_read_engagement`, `ads_read`, `business_management`). Ensure every requested permission is visibly demonstrated in the screencast.
4. **Public Site & Privacy Policy Audit:**
   - Ensure the public Privacy Policy explicitly documents Meta Lead Ads 90-day PII retention, automatic anonymization, and the Data Deletion process.
   - Verify that public marketing pages and `/docs/api` do not advertise exporting raw Meta Lead PII to external BI tools or AI agents.
5. **Database Schema & Scrub Job in `apis-hub`:**
   - Add `pii_expires_at` and `pii_scrubbed_at` (or equivalent metadata) on `channeled_customers` / `facebook_leads` records, implement the scheduled daily scrub command, and add automated tests covering both Case A (Meta-only) and Case B (multi-channel) plus explicit deletion.
6. **Public API & MCP Redaction Filter:**
   - Explicitly verify that `GET /facebook_leads/customer` (or generic customer entity endpoints) and MCP tools strip/redact raw Meta PII fields.
