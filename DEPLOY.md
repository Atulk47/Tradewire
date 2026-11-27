# Deploying a live Tradewire demo

Tradewire is a full stack — Kafka, PostgreSQL, Redis, Prometheus, Grafana and six
Python services — so the simplest faithful way to put it online is **one small Linux
VM running `docker compose`**. This is the real system, not a mock.

> **Cost control (recommended):** you do not need this running 24/7 for a resume. The
> permanent proof is the public GitHub repo + the demo GIF in the README. Spin the VM
> up only when you want a clickable link (before/around an interview or application
> review), share it, then destroy it. Hourly-billed VMs make this nearly free.

## 1. Pick a VM

- **Size:** ~4 GB RAM minimum (Kafka + Postgres + Grafana are the memory hogs), 2 vCPU,
  20 GB disk. 2 GB will likely OOM.
- **Where:** any provider with hourly billing and a Docker image (DigitalOcean,
  Hetzner, Linode, AWS Lightsail, GCP e2-medium, etc.). A 4 GB instance is roughly
  **$12–24/month**, or a few cents/hour if you create-and-destroy per demo.
- **OS:** Ubuntu 22.04/24.04. (The OneDrive/BuildKit snag in the README is Windows-only;
  a Linux VM builds cleanly.)

## 2. Install Docker + clone

```bash
# on the VM, as a sudo user
curl -fsSL https://get.docker.com | sh
sudo usermod -aG docker $USER && newgrp docker
git clone https://github.com/<your-username>/tradewire.git
cd tradewire
```

## 3. Bring up the backend

```bash
docker compose up -d        # init step migrates, seeds and creates topics
docker compose ps           # wait until all services are healthy
```

## 4. Serve the web UI

The UI is a Vite/React app that talks to the API (`:8000`) and market data (`:8001`).
For a demo, the quickest path:

```bash
cd web
# install node if needed: curl -fsSL https://deb.nodesource.com/setup_20.x | sudo -E bash - && sudo apt install -y nodejs
npm install
npm run build                       # produces web/dist (static files)
npx serve -s dist -l 5173           # or any static server
```

### Clean single-URL demo (recommended): put a reverse proxy in front

So visitors hit **one** URL and the browser never sees the internal ports, run
[Caddy](https://caddyserver.com) on the VM. Example `Caddyfile`:

```
your-demo-domain.com {
    handle /api/*   { reverse_proxy localhost:8000 }
    handle /md/*    { reverse_proxy localhost:8001 }
    handle /ws      { reverse_proxy localhost:8001 }
    handle          { reverse_proxy localhost:5173 }   # the UI
}
```

Caddy also gets you free automatic HTTPS. Point a cheap domain (or a free one) at the
VM's IP first. Without a domain you can demo over `http://<vm-ip>/` instead.

## 5. Lock it down (important)

A public exchange means anyone can hit the API. That's fine — it's fake money with
seeded demo accounts and demo API keys — **but only expose the front door**:

- Open **only 80/443** (or 5173 if you skip the proxy) in the provider firewall.
- Do **not** expose Postgres (5432), Redis (6379), Kafka (29092), Prometheus (9090) or
  Grafana (3000) to the internet. Leave them on the Docker network / localhost only.
- If you want to show Grafana, proxy it behind auth too, and change `admin/admin`.

## 6. Share + tear down

Put the link in your README's Demo section. When you're done:

```bash
docker compose down -v      # stop + remove volumes
```

…then delete the VM if you're billing hourly.

---

### Why not a free PaaS (Render/Railway/Fly)?

You *can* split the services across a PaaS, but **managed Kafka with transaction
support** is the sticking point (the engine uses exactly-once read-process-write). The
free tiers also sleep and cap resources. For the money and effort, one small VM running
the exact `docker-compose.yml` is simpler and more honest to what you built.
