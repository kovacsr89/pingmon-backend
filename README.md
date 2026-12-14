# Pingmon Backend

Lightweight Python ingest, RRDtool aggregation, chart rendering, and Cloudflare R2 sync service for **Pingmon**.

- **Live Dashboard:** [pingmon.pages.dev](https://pingmon.pages.dev)  
- **Frontend Repository:** [pingmon-website](https://github.com/kovacsr89/pingmon-website)
- **OpenWrt Repository:** [pingmon-openwrt](https://github.com/kovacsr89/pingmon-openwrt)

---

## Overview

The backend receives periodic probe batches from an OpenWrt router over WireGuard, updates per-target RRDtool round-robin databases, renders dark and light latency/loss PNG graphs alongside JSON statistics, and uploads all artifacts to Cloudflare R2 for zero-egress delivery via Cloudflare Pages.

### Key Capabilities

- **WireGuard-Restricted HTTP Ingest:** Receives probe batches through a dedicated Docker routed bridge (`br-pingmon`), with access controlled by the VPS firewall and application-level source IP validation (`ALLOWED_CLIENT_IP`).
- **RRDtool Time-Series Storage:** Maintains dedicated `.rrd` databases for ~180 IPv4 and IPv6 endpoints across cloud providers, CDNs, and Tier-1 backbones.
- **Hourly Chart & JSON Rendering:** Generates `1553 × 394` px dark/light PNG graphs and aggregated JSON payloads for **24-hour (`1d`)**, **7-day (`7d`)**, and **30-day (`30d`)** windows. Chart generation is scheduled at minute `:02` of each hour, with the goal of publishing updated artifacts to Cloudflare R2 before minute `:03`.
- **Cloudflare R2 Synchronization:** Uploads rendered charts, JSON summaries, and the network directory (`networks.json`) directly to Cloudflare R2.
- **Hardened Container Runtime:** Runs with a read-only root filesystem, dropped Linux capabilities (`cap_drop: ALL`), `no-new-privileges`, and an integrated `/healthz` check.

---

## System Architecture

```text
+-----------------------+      WireGuard      +----------------------------+
|    OpenWrt Router     | ------------------> |      Pingmon Backend       |
|  fping (8s intervals)   |    2-min batches    |  Python Ingest + RRDtool   |
+-----------------------+                     +-------------+--------------+
                                                            |
                                                            | Hourly PNG + JSON
                                                            v
+-----------------------+     R2 Binding      +----------------------------+
|    Web Browser UI     | <------------------ |   Cloudflare Pages & R2    |
|  (pingmon.pages.dev)  |    /charts & /api   |    Zero-egress storage     |
+-----------------------+                     +----------------------------+
```

### Measurement Timing

Probes run at 8-second intervals, while the 12 results from each 120-second measurement cycle are mapped to consecutive 10-second RRDtool time slots. These timestamps are logical storage slots, not exact ICMP transmission times.

---

## Repository Structure

```text
├── config/
│   ├── providers.json          # Provider metadata (ASNs, PeeringDB, Looking Glass URLs)
│   └── *.conf                  # IPv4 & IPv6 target lists grouped by provider/category
├── .env.example                # Environment variable template
├── .gitignore
├── app.py                      # Python ingest, RRD processing, scheduling, and R2 sync
├── Dockerfile                  # Container image definition (Python + RRDtool)
├── docker-compose.yml          # Hardened Compose stack with routed WireGuard bridge
├── LICENSE                     # MIT License
├── README.md
└── requirements.txt            # Python dependencies
```

---

## Configuration

Configure the service using the environment variables below. Copy `.env.example` to `.env` before deployment and supply your own credentials.

| Variable | Description | Default |
| :--- | :--- | :--- |
| `DATA_DIR` | Directory inside the container for `.rrd` databases and temporary artifacts | `/data` |
| `CONF_DIR` | Read-only configuration directory mounted from `./config` | `/config` |
| `LISTEN_HOST` | Bind address for the HTTP ingest server | `0.0.0.0` |
| `ALLOWED_CLIENT_IP` | WireGuard client IP permitted to submit probe batches | *(required)* |
| `LOG_LEVEL` | Application logging verbosity (`DEBUG`, `INFO`, `WARNING`, `ERROR`) | `INFO` |
| `R2_ACCOUNT_ID` | Cloudflare Account ID | *(required)* |
| `R2_ACCESS_KEY_ID` | Cloudflare R2 S3-compatible Access Key ID | *(required)* |
| `R2_SECRET_ACCESS_KEY` | Cloudflare R2 S3-compatible Secret Access Key | *(required)* |
| `R2_BUCKET_NAME` | Target Cloudflare R2 bucket name | *(required)* |
| `PUBLIC_API_BASE_URL` | Base URL embedded in generated API metadata | `https://pingmon.pages.dev/api` |

---

## Deployment (Docker Compose)

1. **Prepare local directories and environment:**
   ```bash
   mkdir -p data
   cp .env.example .env
   # Edit .env with your WireGuard client IP and Cloudflare R2 credentials
   ```

2. **Start the service:**
   ```bash
   docker compose up -d --build
   ```

3. **Verify container health:**
   ```bash
   docker compose ps
   docker compose logs -f pingmon
   ```

### Routed Docker Network Note

`docker-compose.yml` configures a routed bridge network (`br-pingmon`, `172.19.1.0/24`) with `com.docker.network.bridge.trusted_host_interfaces: wg0`. The OpenWrt router can reach the container directly at `172.19.1.2:8080` over WireGuard without a conventional host-port mapping, preserving the router's WireGuard source IP for `ALLOWED_CLIENT_IP` validation.

**Security:** Docker routed mode and `published: 0` do not, by themselves, restrict access to WireGuard. The VPS must enforce the intended source and interface restrictions in its forwarding firewall rules (for example, nftables). Verify these rules before exposing the service.

**WireGuard Requirement:** The backend receives probe data through an independently configured WireGuard tunnel. Tunnel configuration, routing, and key management are handled outside this repository and must be configured separately.

Never commit `.env` or Cloudflare R2 credentials. Keep `.env` and the persistent `data/` directory out of version control (for example, via `.gitignore`).

---

## License

This project is open source and available under the [MIT License](LICENSE).