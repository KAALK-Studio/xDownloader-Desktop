# xDownloader (Desktop)

Cross-platform desktop download manager built in Rust and Slint for **Windows**, **Linux**, and **macOS**.

Developed by [Hoorband](https://hoorband.com) (`info@hoorband.com`).

## Features

- **Multi-Segment HTTP/HTTPS Engine:** Parallel range segments (1 to 32) with dynamic connection work-stealing, resume support, and automatic `.torrent` URL handoff.
- **Interactive HTTP Security & Auth:** Basic and Digest authentication prompts, untrusted SSL/TLS SHA-256 certificate inspection, and HTTPS-to-HTTP redirect confirmation.
- **BitTorrent & Magnet Support:** Built-in pure-Rust engine with DHT, UPnP port forwarding, magnet metadata prefetch, selective file tree downloads, and seeding control.
- **Queue, Scheduler & Speed Limiter:** Configurable parallel download slots, active time window scheduler, live upload/download speed caps, and an 8-second rolling average speed monitor chart.
- **Desktop Integration:** Native folder/file pickers, drag-free queue ordering, List and Grid views, bilingual English (LTR) and Persian (RTL) interface, Light/Dark/System themes, 8 accent colors, and minimize-to-tray support.

## Repository Structure

- `Cargo.toml`, `build.rs` — Rust crate manifest and Slint compiler build script
- `src/` — Application core, SQLite persistence, HTTP/BitTorrent engines, and UI bridge
- `ui/` — Slint interface modules
- `assets/fonts/` — Bundled `Vazirmatn` font files (`vazirmatn_{regular,medium,semibold,bold}.ttf`)
- `packaging/` — Desktop bundle metadata for Linux and macOS
- `.github/workflows/build-and-release.yml` — Automated multi-OS CI and Release workflow

## Building from Source

### Prerequisites

- Rust stable toolchain (`rustup`)
- On **Ubuntu / Debian Linux**, install the required system libraries:

```bash
sudo apt-get update
sudo apt-get install -y \
  build-essential pkg-config \
  libxcb-shape0-dev libxcb-xfixes0-dev libxkbcommon-dev \
  libfontconfig1-dev libfreetype-dev libgbm-dev libinput-dev \
  libdrm-dev libegl1-mesa-dev libgtk-3-dev \
  libayatana-appindicator3-dev libxdo-dev libssl-dev
```

### Build and Run

```bash
cargo build --release
cargo run --release
```

## Automated Releases (GitHub Actions)

Every push to `main`/`master` verifies compilation across Windows (`x86_64`), Ubuntu Linux (`x86_64`), macOS Apple Silicon (`arm64`), and macOS Intel (`x86_64`).

To publish a release automatically with prebuilt packages attached:

```bash
git tag v1.0.0
git push origin v1.0.0
```

You can also trigger a release manually from the **Actions** tab via **Run workflow** by entering a `release_tag` (e.g., `v1.0.0`).
