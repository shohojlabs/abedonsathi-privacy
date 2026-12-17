# AbedonSathi — Privacy Policy & Live Circulars Feed

Public GitHub Pages repository for **AbedonSathi** (`com.abedonsathi.app`) by **Shohoj Labs**.

## Live Public Endpoints (GitHub Pages)
- **Landing Page:** `https://shohojlabs.github.io/abedonsathi-privacy/`
- **Privacy Policy (Google Play):** `https://shohojlabs.github.io/abedonsathi-privacy/privacy-policy.html`
- **Auto-Synced Circulars Feed:** `https://shohojlabs.github.io/abedonsathi-privacy/circulars.json`

## Auto-Sync Schedule
GitHub Actions runs `scripts/sync_circulars.py` 5 times daily during Bangladesh office hours (`10:15 AM, 1:15 PM, 4:15 PM, 8:15 PM, 12:15 AM BST`) to fetch active government recruitment links from `alljobs.teletalk.com.bd`, resolve direct `*.teletalk.com.bd` portals, remove expired deadlines, and keep `https://alljobs.teletalk.com.bd/` permanently pinned at `#1`.

## Setup Checklist (Fresh Repo)
1. Enable **Settings → Pages → Source: Deploy from a branch (`main` / `/root`)**.
2. Go to **Settings → Actions → General → Workflow permissions** and ensure **Read and write permissions** is enabled.
3. Open **Actions → Auto-Sync BD Govt Job Circulars → Run workflow** for the first live sync.
