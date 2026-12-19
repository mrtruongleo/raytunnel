# Raytunnel 🚀

Raytunnel là một **reverse tunnel tự-host** (HTTP và SSH forwarding) siêu nhẹ, thiết kế cho môi trường **Homelab cá nhân** — nơi bạn vừa là người vận hành server, vừa là người dùng duy nhất.

> [!NOTE]
> **Raytunnel không phải ngôi thay thế Ngrok hay Gradio.** Ngrok và Gradio Tunneling là dịch vụ public cloud — tiện nhưng phụ thuộc vào hạ tầng bên thứ ba, có giới hạn băng thông, và dữ liệu đi qua server của họ. Raytunnel chạy **hoàn toàn trên hạ tầng của bạn**, tối ưu cho việc kết nối Kaggle/Colab về Homelab riêng — ai có token mới dùng được.

## 🌟 Tính năng nổi bật

- **Hoàn toàn tự-host**: Không phụ thuộc bất kỳ cloud service nào bên ngoài — dữ liệu chỉ đi qua server của bạn.
- **Tương thích Cloudflare Tunnel (Path-Based Routing)**: Mặc định route qua `https://s.yourdomain.com/<slug>` (ví dụ `https://s.ray.ac/rvc-abc123`) trên **1 cổng duy nhất `8001`** — không cần wildcard SSL 2 cấp `*.s.yourdomain.com` (vốn bị Cloudflare Free từ chối).
- **RTC Mesh SSH (`raytc`)**: Tích hợp `rtc` (`--rtc-apikey` / `RTC_APIKEY`) để cấp IP mesh `100.64.0.x` cho SSH trực tiếp qua WebSocket/WireGuard relay — không cần mở dải port TCP `2200-2300` qua Cloudflare Tunnel.
- **Bảo mật bằng Token**: Chỉ worker nào có đúng token mới kết nối được.
- **Thân thiện Notebook**: API `raytunnel.start(background=True)` chạy ngầm trong Jupyter/Kaggle/Colab không block cell.

---

## 📐 Kiến trúc hoạt động

```mermaid
sequenceDiagram
    participant Client as Kaggle / Colab / Remote Worker
    participant CF as Cloudflare Tunnel (s.ray.ac)
    participant Server as Raytunnel Server (:8001)
    participant RTC as RTC Mesh (wss://rtc.ray.ac)
    participant User as Terminal / Studio Backend

    Client->>Server: wss://s.ray.ac/ws/control?token=...&subdomain=rvc123&route_mode=path
    Server-->>Client: Slug: rvc123 → https://s.ray.ac/rvc123
    Client->>RTC: rtc up (nếu có RTC_APIKEY) → 100.64.0.x
    Client->>Server: rtc_info {rtc_ip: 100.64.0.x, ssh_port: 2222}

    Note over User,Client: HTTP & WebSocket (Socket.IO) qua 1 cổng 8001
    User->>CF: https://s.ray.ac/rvc123/socket.io/...
    CF->>Server: Forward HTTP/WS → cổng 8001
    Server->>Client: open_channel (wss://s.ray.ac/ws/data)
    Client->>Client: Forward tới app local (127.0.0.1:8000)

    Note over User,Client: SSH qua RTC Mesh (không cần mở port 2200-2300)
    User->>RTC: ssh -p 2222 root@100.64.0.x
    RTC-->>Client: WireGuard / WebSocket tunnel tới sshd (:2222)
```

### Phân vai các cổng (v0.2.0+)

| Cổng | Mục đích |
|------|----------|
| `8001` | **Cổng chính duy nhất cho Cloudflare Tunnel**: FastAPI Control/Data WS (`/ws/control`, `/ws/data`), Path-Routing HTTP & WS (`/<slug>/*`), `/health`, `/dashboard` |
| `8000` | *(Tuỳ chọn legacy)* TCP raw proxy cho `route_mode=subdomain` (`*.s.yourdomain.com`) |
| `2200-2300` | *(Tắt mặc định)* Chỉ mở khi bật `RAYTUNNEL_LEGACY_SSH=1` hoặc `--legacy-ssh` |

> [!IMPORTANT]
> Với Cloudflare Tunnel, chỉ cần trỏ **1 hostname duy nhất** `s.yourdomain.com` → `http://<server-ip>:8001`. Không cần tạo `*.s.yourdomain.com`.

---

## ⚡ Quick Start — Chạy trong 5 phút

Sau đây là ví dụ toàn luồng: một **GPU worker chạy OmniVoice trên Kaggle**, bạn kết nối và gọi API từ máy local qua tunnel.

### Bước 1 — Chạy Raytunnel Server (Docker, trên Homelab)

```bash
# Tạo file .env
cat > .env <<'EOF'
RAYTUNNEL_TOKEN=my_super_secret_token_2024
DOMAIN=s.yourdomain.com
RAYTUNNEL_UPSTREAM_TIMEOUT=300
EOF

# Kéo image dựng sẵn từ GHCR và khởi chạy (khuyên dùng)
docker compose pull && docker compose up -d
# (Nếu muốn build từ source local trong repo: docker compose up -d --build)

# Kiểm tra server sẵn sàng
curl http://localhost:8001/health
# → {"status": "ok", "version": "0.2.2", "active_tunnels": 0, "route_mode": "path"}
```

> [!TIP]
> Dùng Docker Compose hoặc muốn cập nhật image mới từ GitHub Actions? Xem [hướng dẫn đầy đủ ở mục 1](#1-triển-khai-server-trên-proxmox-container--vps) và [mục 1.1](#11-cập-nhật-docker-image-lên-bản-mới-github-actions--ghcr) bên dưới.

---

### Bước 2 — Kết nối Worker từ Kaggle / Colab Notebook

Chạy các cell sau trong notebook:

**Cell 1 — Cài raytunnel + khởi động web app (OmniVoice):**
```python
!pip install raytunnel -q

# Khởi chạy OmniVoice server ở cổng 8000 (thay bằng app của bạn)
import subprocess
subprocess.Popen(["python", "-m", "omnivoice.server", "--port", "8000"])
```

**Cell 2 — Kết nối tunnel:**
```python
import raytunnel

# Trên Kaggle — đọc token từ Kaggle Secrets (Add-ons → Secrets)
from kaggle_secrets import UserSecretsClient
token = UserSecretsClient().get_secret("RAYTUNNEL_TOKEN")

# Trên Colab — thay bằng:
# from google.colab import userdata
# token = userdata.get("RAYTUNNEL_TOKEN")

handle = raytunnel.start(
    server="s.yourdomain.com",     # domain của raytunnel server
    token=token,                   # token phải khớp với server
    http_port=8000,                # cổng web app đang chạy trên Kaggle
    ssh=True,                      # bật SSH terminal
    subdomain="omni-worker",       # URL sẽ là omni-worker.s.yourdomain.com
    background=True
)

# Đợi tunnel thiết lập (thường 3-8 giây)
raytunnel.allocated_event.wait(timeout=30)
print(raytunnel.allocated_info)
```

Output mong đợi:
```
✔ Raytunnel Established Successfully!
{
  "url": "https://omni-worker.s.yourdomain.com",
  "ssh_port": 2200,
  "ssh_cmd": "ssh -i ~/.ssh/raytunnel_id_ed25519 -p 2200 root@s.yourdomain.com"
}
```

---

### Bước 3 — Gọi API từ máy local (App Client)

Khi tunnel đã lên, **không cần thêm bất kỳ cấu hình nào**. Gọi API qua URL HTTPS bình thường:

```python
import requests

BASE_URL = "https://omni-worker.s.yourdomain.com"

# Health check — kiểm tra worker sẵn sàng
resp = requests.get(f"{BASE_URL}/health")
print(resp.json())
# → {"status": "ok", "model": "omnivoice-v2", "device": "cuda"}

# Inference OmniVoice — gửi audio để nhận kết quả xử lý
with open("input.wav", "rb") as f:
    resp = requests.post(
        f"{BASE_URL}/inference",
        files={"audio": ("input.wav", f, "audio/wav")},
        data={"speaker": "target_speaker"},
    )

with open("output.wav", "wb") as f:
    f.write(resp.content)

print("Done! output.wav saved.")
```

SSH trực tiếp vào Kaggle instance:
```bash
# Lấy private key từ Kaggle (cần chạy 1 lần)
# Trong notebook cell:
# with open("/root/.ssh/raytunnel_id_ed25519") as f: print(f.read())
# → Copy nội dung, paste vào ~/raytunnel_key trên máy local

chmod 600 ~/raytunnel_key
ssh -i ~/raytunnel_key -p 2200 root@s.yourdomain.com
```

> [!NOTE]
> App client local **không cần token** — token chỉ cần ở phía Kaggle/Colab worker khi kết nối vào raytunnel server. Mọi HTTP request từ máy local đến `*.s.yourdomain.com` đi qua tunnel trong suốt.

---

## 📦 Cấu trúc dự án

```
raytunnel/
├── src/                        # Source code Python
├── Dockerfile                  # Docker image definition
├── compose.yaml                # Docker Compose config
├── example-env                 # Template file biến môi trường
├── raytunnel-server.service    # Systemd service file
├── pyproject.toml
└── README.md
```

---

## 📥 Cài đặt

### Cài từ PyPI (khuyên dùng)

```bash
uv pip install raytunnel
# hoặc: pip install raytunnel
```

### Cài từ source (GitHub)

```bash
uv pip install git+https://github.com/mrtruongleo/raytunnel.git
# hoặc: pip install git+https://github.com/mrtruongleo/raytunnel.git
```

### Cài ở chế độ editable (phát triển local)

```bash
git clone https://github.com/mrtruongleo/raytunnel.git
cd raytunnel
uv pip install -e .
```

---

## 🛠 Hướng dẫn Cấu hình & Triển khai

### 1. Triển khai Server (Trên Proxmox Container / VPS)

Bạn có ba cách để chạy server:

#### Cách A: Chạy trực tiếp qua Systemd Service (Khuyên dùng)

1. Cài đặt package `raytunnel` trên container:
   ```bash
   uv pip install raytunnel
   # hoặc: pip install raytunnel
   ```
2. Copy file `raytunnel-server.service` vào `/etc/systemd/system/`:
   ```bash
   cp raytunnel-server.service /etc/systemd/system/
   ```
3. Chỉnh sửa dòng `ExecStart` trong file service — thêm token và domain thực:
   ```ini
   ExecStart=/usr/local/bin/raytunnel server --host 0.0.0.0 --port 8001 --tcp-port 8000 --token your_very_strong_token --domain s.yourdomain.com
   ```
4. Kích hoạt và chạy dịch vụ:
   ```bash
   sudo systemctl daemon-reload
   sudo systemctl enable --now raytunnel-server
   sudo systemctl status raytunnel-server
   ```

#### Cách B: Chạy qua Docker Compose (Khuyên dùng với GHCR Image)

1. Tạo file `compose.yaml` trên server (dùng image dựng sẵn từ GitHub Actions):
   ```yaml
   services:
     raytunnel-server:
       image: ghcr.io/mrtruongleo/raytunnel:latest  # hoặc :main / :v0.2.2 (ghim version)
       container_name: raytunnel-server
       restart: unless-stopped
       ports:
         - "${PORT:-8001}:8001"               # Cổng chính: WS control/data + Path-Routing HTTP/WS
         - "${TCP_PORT:-8000}:8000"           # (Tuỳ chọn legacy) Host-header HTTP router
       volumes:
         - raytunnel_data:/data               # Lưu mật khẩu dashboard bền vững qua các lần update
       environment:
         - RAYTUNNEL_TOKEN=${RAYTUNNEL_TOKEN}
         - DOMAIN=${DOMAIN:-s.yourdomain.com}
         - HOST=${HOST:-0.0.0.0}
         - PORT=${PORT:-8001}
         - TCP_PORT=${TCP_PORT:-8000}
         - RAYTUNNEL_DATA_DIR=/data
         - RAYTUNNEL_LEGACY_SSH=${RAYTUNNEL_LEGACY_SSH:-0}
         - RAYTUNNEL_UPSTREAM_TIMEOUT=${RAYTUNNEL_UPSTREAM_TIMEOUT:-300}

   volumes:
     raytunnel_data:
   ```
2. Copy `example-env` thành `.env` (hoặc tự tạo `.env`) và điền token + domain thực:
   ```env
   RAYTUNNEL_TOKEN=your_very_strong_token
   DOMAIN=s.yourdomain.com
   RAYTUNNEL_UPSTREAM_TIMEOUT=300
   ```
3. Kéo image mới nhất và khởi chạy:
   ```bash
   docker compose pull && docker compose up -d
   ```
   *(Nếu bạn clone repo và muốn tự build tại máy từ source local, chạy `docker compose up -d --build`.)*

Verify sau khi start:
```bash
docker logs raytunnel-server --tail 20
curl http://localhost:8001/health   # → {"status": "ok", "version": "0.2.2", ...}
```

> [!WARNING]
> **Không dựa vào giá trị mặc định** `${RAYTUNNEL_TOKEN:-change-me}` trong `compose.yaml`. Luôn khai báo token thực trong file `.env` đặt cùng thư mục với `compose.yaml`.

#### Cách C: Chạy qua Docker CLI trực tiếp

```bash
docker run -d --name raytunnel-server \
  --restart unless-stopped \
  -p 8001:8001 \
  -v raytunnel_data:/data \
  -e RAYTUNNEL_TOKEN="your_very_strong_token" \
  -e DOMAIN="s.yourdomain.com" \
  -e RAYTUNNEL_UPSTREAM_TIMEOUT="300" \
  ghcr.io/mrtruongleo/raytunnel:latest
```
*(Nếu dùng chế độ legacy subdomain/SSH thì thêm `-p 8000:8000 -p 2200-2300:2200-2300 -e RAYTUNNEL_LEGACY_SSH="1"`.)*

#### 1.1 Cập nhật Docker Image lên bản mới (GitHub Actions → GHCR)

Mỗi khi push lên GitHub, workflow `.github/workflows/docker.yml` tự động build & đẩy image lên GitHub Container Registry (`ghcr.io`):

| Sự kiện push | Tags được build & push |
|--------------|------------------------|
| Push vào nhánh `main` | `ghcr.io/mrtruongleo/raytunnel:latest`, `ghcr.io/mrtruongleo/raytunnel:main` |
| Push git tag `vX.Y.Z` | `ghcr.io/mrtruongleo/raytunnel:latest`, `ghcr.io/mrtruongleo/raytunnel:vX.Y.Z` |

**Đăng nhập GHCR (chỉ cần nếu package để Private):**
```bash
# Tạo GitHub Personal Access Token (classic) có quyền read:packages
echo "$GHCR_TOKEN" | docker login ghcr.io -u mrtruongleo --password-stdin
```
*(Nếu package ở chế độ Public thì không cần đăng nhập.)*

**Nếu chạy bằng Docker Compose:**
```bash
# Đứng tại thư mục chứa compose.yaml trên server
docker compose pull
docker compose up -d
```

**Nếu chạy bằng Docker CLI (`docker run`):**
```bash
docker pull ghcr.io/mrtruongleo/raytunnel:latest
docker stop raytunnel-server && docker rm raytunnel-server
# Sau đó chạy lại lệnh `docker run` ở Cách C (giữ nguyên `-v raytunnel_data:/data`)
```

**Xác minh sau khi cập nhật & dọn image cũ:**
```bash
curl -s http://localhost:8001/health
# hoặc kiểm tra qua domain public:
curl -s https://s.yourdomain.com/health
# → {"status": "ok", "version": "0.2.2", ...}

# Dọn layer/image cũ không còn dùng
docker image prune -f
```

> [!TIP]
> **Rollback nhanh:** Nếu bản mới gặp sự cố, đổi tag trong `compose.yaml` về bản ổn định trước (ví dụ `ghcr.io/mrtruongleo/raytunnel:v0.2.1`) rồi chạy lại `docker compose pull && docker compose up -d`.

> [!NOTE]
> Việc restart container `raytunnel-server` chỉ làm gián đoạn tunnel khoảng **~5 giây**. Các worker Colab/Kaggle đang chạy sẽ tự động kết nối lại sau 5 giây — các job nền (như training trên GPU) không bị dừng.

---

### 2. Cấu hình DNS & Reverse Proxy

#### 2.1 DNS trên Cloudflare

Tạo 2 bản ghi CNAME (hoặc A) trỏ về IP public của homelab:

| Type | Name | Target | Proxy |
|------|------|--------|-------|
| `CNAME` | `s` | `ip.yourdomain.com` | Proxied ☁️ |
| `CNAME` | `*.s` | `ip.yourdomain.com` | **DNS only** 🔘 |

> [!WARNING]
> Cloudflare **Free plan không hỗ trợ Proxied wildcard** — bắt buộc để `*.s` là **DNS only** (grey cloud). Verify bằng: `dig rvc.s.yourdomain.com @1.1.1.1 +short`

#### 2.2 Port Forwarding trên Router

| External Port | Internal IP | Internal Port | Protocol |
|--------------|-------------|---------------|----------|
| `443` | IP của reverse proxy | `443` | TCP |
| `2200-2300` | IP của raytunnel server | `2200-2300` | TCP |

> [!NOTE]
> Cổng `2200-2300` chỉ thực sự listen sau khi có client kết nối. `Connection refused` trên cổng này là bình thường khi chưa có tunnel nào hoạt động.

---

#### 2.3 Cấu hình Traefik (Nếu bạn dùng Traefik)

Thêm service raytunnel vào Traefik bằng cách tạo một file config động trong thư mục dynamic config của Traefik (ví dụ: `./external/raytunnel.yaml`):

```yaml
http:
  routers:
    # Control plane: WebSocket /ws/control + Dashboard — cổng 8001 (FastAPI)
    raytunnel-control:
      rule: "Host(`s.yourdomain.com`)"
      entryPoints:
        - websecure
      service: raytunnel-api
      tls:
        certResolver: production

    # Tunnel traffic: worker.s.yourdomain.com — cổng 8000 (TCP router)
    raytunnel-tunnel:
      rule: "HostRegexp(`{subdomain:[a-z0-9-]+}.s.yourdomain.com`)"
      entryPoints:
        - websecure
      service: raytunnel-tcp
      tls:
        certResolver: production

  services:
    raytunnel-api:
      loadBalancer:
        servers:
          - url: "http://<IP_RAYTUNNEL_SERVER>:8001"   # Control/WS API

    raytunnel-tcp:
      loadBalancer:
        servers:
          - url: "http://<IP_RAYTUNNEL_SERVER>:8000"   # HTTP tunnel routing
```

> [!NOTE]
> Thay `<IP_RAYTUNNEL_SERVER>` bằng IP thực của container/VPS đang chạy raytunnel server. Đảm bảo thư mục dynamic config của Traefik đang được watch (thường cấu hình qua `providers.file.directory` trong `traefik.yaml`).

---

#### 2.4 Cấu hình Nginx Proxy Manager (Nếu bạn dùng NPM)

Nginx Proxy Manager cần **2 Proxy Host** riêng biệt. Cả hai đều cần bật **SSL với Let's Encrypt**.

##### Proxy Host 1 — Control Plane (`s.yourdomain.com`)

Vào **Proxy Hosts → Add Proxy Host**, điền như sau:

| Trường | Giá trị |
|--------|---------|
| Domain Names | `s.yourdomain.com` |
| Scheme | `http` |
| Forward Hostname/IP | `<IP_RAYTUNNEL_SERVER>` |
| Forward Port | `8001` |
| Websockets Support | ✅ Bật |
| Block Common Exploits | ✅ Bật |

Tab **SSL**: Chọn **Request a new SSL Certificate**, bật **Force SSL** và **HTTP/2 Support**.

##### Proxy Host 2 — Tunnel Traffic (`*.s.yourdomain.com`)

Vào **Proxy Hosts → Add Proxy Host**, điền như sau:

| Trường | Giá trị |
|--------|---------|
| Domain Names | `*.s.yourdomain.com` |
| Scheme | `http` |
| Forward Hostname/IP | `<IP_RAYTUNNEL_SERVER>` |
| Forward Port | `8000` |
| Websockets Support | ✅ Bật |
| Block Common Exploits | ✅ Bật |

Tab **SSL**: Chọn **Request a new SSL Certificate** — NPM sẽ issue wildcard cert qua DNS Challenge.

> [!IMPORTANT]
> **Wildcard SSL (`*.s.yourdomain.com`) bắt buộc phải dùng DNS Challenge** (HTTP Challenge không hỗ trợ wildcard). Trong NPM, tab SSL → chọn DNS Challenge provider (ví dụ Cloudflare) → nhập API Token Cloudflare có quyền `Zone:DNS:Edit`.

> [!WARNING]
> NPM không thực hiện routing theo subdomain ở tầng ứng dụng — toàn bộ `*.s.yourdomain.com` được forward thẳng về cổng `8000` của raytunnel server, và **raytunnel server tự xử lý routing** dựa vào `Host` header. Đây là hành vi đúng và mong muốn.

Tab **Advanced** của Proxy Host 2, thêm custom Nginx config để đảm bảo `Host` header được truyền đúng:

```nginx
proxy_set_header Host $host;
proxy_set_header X-Real-IP $remote_addr;
proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
proxy_set_header X-Forwarded-Proto $scheme;
```

---

### 3. Cấu hình Token — Đồng bộ 3 phía

Raytunnel xác thực kết nối bằng **một token bí mật duy nhất** — phải khớp nhau ở cả ba nơi:

```
[Server] ←— token —→ [Kaggle/Colab Worker] ←— tunnel —→ [App Client Local]
```

| Phía | Nơi đặt token | Ví dụ |
|------|---------------|-------|
| **Raytunnel Server** | Tham số `--token` hoặc biến môi trường `RAYTUNNEL_TOKEN` | Xem mục 1 ở trên |
| **Kaggle/Colab Worker** | Tham số `--token` hoặc biến môi trường `RAYTUNNEL_TOKEN` | Xem mục 3 dưới đây |
| **App Client Local** | Không cần — client local kết nối qua URL tunnel HTTPS/WSS, không qua token trực tiếp | Ví dụ: `requests.post("https://my-worker.s.yourdomain.com/predict", ...)` |

> [!IMPORTANT]
> Token chỉ dùng để **xác thực kết nối WebSocket control** giữa Kaggle/Colab worker và raytunnel server. Sau khi tunnel thiết lập, app client local truy cập qua URL HTTPS bình thường — **không cần token**. Bảo mật tầng ứng dụng (API key, auth header, v.v.) là trách nhiệm của web app bạn đang chạy trên Kaggle/Colab.

#### Cách đặt token an toàn (tránh hardcode)

**Trên Kaggle**: Dùng Kaggle Secrets (Add-ons → Secrets):
```python
from kaggle_secrets import UserSecretsClient
import os

secrets = UserSecretsClient()
os.environ["RAYTUNNEL_TOKEN"] = secrets.get_secret("RAYTUNNEL_TOKEN")
```

**Trên Colab**: Dùng Colab Secrets (🔑 biểu tượng chìa khóa ở sidebar):
```python
from google.colab import userdata
import os

os.environ["RAYTUNNEL_TOKEN"] = userdata.get("RAYTUNNEL_TOKEN")
```

Sau khi set env, tất cả các lệnh `raytunnel client` sẽ tự đọc token từ `RAYTUNNEL_TOKEN` — không cần truyền `--token` tường minh:
```bash
raytunnel client --server s.yourdomain.com --port 8000 --subdomain my-kaggle-job
```

---

### 4. Cài đặt & Sử dụng Client (Trên Kaggle / Colab / Máy trạm)

```bash
# Cài đặt từ PyPI (khuyên dùng)
uv pip install raytunnel
# hoặc: pip install raytunnel

# Hoặc cài từ GitHub (lấy code mới nhất chưa release)
uv pip install git+https://github.com/mrtruongleo/raytunnel.git
```

#### Cách A: Sử dụng Command Line (CLI)

```bash
# Truyền token tường minh
raytunnel client \
  --server s.yourdomain.com \
  --token your_very_strong_token \
  --port 8000 \
  --ssh \
  --subdomain my-kaggle-job

# Hoặc dùng biến môi trường RAYTUNNEL_TOKEN (không cần --token)
export RAYTUNNEL_TOKEN="your_very_strong_token"
raytunnel client --server s.yourdomain.com --port 8000 --ssh --subdomain my-kaggle-job
```

#### Cách B: Chạy Programmatic qua `subprocess.Popen` (Kaggle)

> [!WARNING]
> **Kaggle không hỗ trợ background process qua `!command &`** — sẽ gặp lỗi `OSError: Background processes not supported`. Phải dùng `subprocess.Popen`.

```python
import subprocess, time, os

# Bước 1: Load token từ Kaggle Secrets (hoặc set trực tiếp)
from kaggle_secrets import UserSecretsClient
os.environ["RAYTUNNEL_TOKEN"] = UserSecretsClient().get_secret("RAYTUNNEL_TOKEN")

# Trên Colab, thay bằng:
# from google.colab import userdata
# os.environ["RAYTUNNEL_TOKEN"] = userdata.get("RAYTUNNEL_TOKEN")

# Bước 2: Khởi động tunnel — token được đọc tự động từ RAYTUNNEL_TOKEN
proc = subprocess.Popen(
    [
        "raytunnel", "client",
        "--server", "s.yourdomain.com",
        # không cần --token vì đã set RAYTUNNEL_TOKEN ở env
        "--port", "8000",          # Cổng local của Web App (Gradio, FastAPI, v.v.)
        "--ssh",                   # Bật SSH Terminal
        "--subdomain", "my-worker" # Subdomain mong muốn
    ],
    env=os.environ,                # Truyền env có RAYTUNNEL_TOKEN vào subprocess
    stdout=open("raytunnel.log", "w"),
    stderr=subprocess.STDOUT
)
print(f"Raytunnel PID: {proc.pid}")

# Bước 3: Chờ kết nối thiết lập (thường 3-8 giây)
time.sleep(8)
with open("raytunnel.log") as f:
    print(f.read())
```

Kết quả mong đợi trong log:
```
✔ Raytunnel Established Successfully!
HTTP Web App URL: https://my-worker.s.yourdomain.com
SSH Command: ssh -i ~/.ssh/raytunnel_id_ed25519 -p 2200 root@s.yourdomain.com
```

Dừng tunnel:
```python
proc.terminate()
```

#### Cách C: Python API `raytunnel.start()` — Sạch nhất cho Notebook

Đây là cách tinh gọn nhất, dùng Python API tích hợp sẵn của raytunnel, không cần quản lý subprocess thủ công:

```python
import raytunnel, os

# Bước 1: Load token (Kaggle)
from kaggle_secrets import UserSecretsClient
token = UserSecretsClient().get_secret("RAYTUNNEL_TOKEN")

# Trên Colab, thay bằng:
# from google.colab import userdata
# token = userdata.get("RAYTUNNEL_TOKEN")

# Bước 2: Khởi động tunnel ở nền (background=True không block cell)
handle = raytunnel.start(
    server="s.yourdomain.com",
    token=token,
    http_port=8000,     # Cổng local của web app
    ssh=True,           # Bật SSH Terminal
    subdomain="my-worker",
    background=True
)

# Bước 3: Đợi tunnel thiết lập và lấy thông tin kết nối
raytunnel.allocated_event.wait(timeout=30)  # Chờ tối đa 30 giây
print(raytunnel.allocated_info)
# → {"url": "https://my-worker.s.yourdomain.com", "ssh_port": 2200, "ssh_cmd": "ssh ..."}
```

Dừng tunnel:
```python
handle.stop()
```

> [!NOTE]
> `raytunnel.allocated_event` là `threading.Event` — `.wait(timeout=30)` block cho đến khi tunnel thiết lập xong hoặc hết timeout. Sau khi event được set, `raytunnel.allocated_info` chứa đầy đủ URL và SSH command.

---

## 🔒 Cơ chế Bảo mật của SSH

Khi bạn khởi chạy client với tùy chọn `--ssh`:
1. Client kiểm tra và tự động cài đặt `openssh-server` nếu môi trường chưa có.
2. Sinh một cặp khóa SSH tạm thời: Private key `~/.ssh/raytunnel_id_ed25519` và Public key được tự động thêm vào `~/.ssh/authorized_keys`.
3. Khởi chạy `sshd` ở cổng 2222 trong phạm vi user-space.
4. Server cấp phát một cổng SSH ngẫu nhiên trong dải `2200-2300` chuyển tiếp về client.
5. Để kết nối SSH vào Kaggle từ máy cá nhân:
   ```bash
   # Copy private key từ Kaggle về máy, sau đó:
   ssh -i raytunnel_id_ed25519 -p 2200 root@s.yourdomain.com
   ```
   Server cấm đăng nhập bằng mật khẩu và chỉ nhận đúng khóa đã đăng ký — đảm bảo không ai brute-force được.

---

## 🌐 Sử dụng Tunnel sau khi kết nối

Sau khi client kết nối thành công, log sẽ in ra thông tin cần dùng:

```
✔ Raytunnel Established Successfully!
HTTP Web App URL : https://my-worker.s.yourdomain.com
SSH Command      : ssh -i ~/.ssh/raytunnel_id_ed25519 -p 2200 root@s.yourdomain.com
```

### 🖥 Truy cập Web App qua HTTP Tunnel

Mở trình duyệt và truy cập URL được in ra — web app chạy trên remote instance (Gradio, FastAPI, RVC, v.v.) sẽ hiển thị như một trang web bình thường:

```
https://my-worker.s.yourdomain.com
```

Tất cả HTTP/HTTPS request (kể cả WebSocket) đều được tunnel tự động. Không cần cấu hình thêm bất cứ điều gì phía ứng dụng.

---

### 🔌 Tích hợp API từ máy local (App Client)

> [!NOTE]
> **App client local không cần token** — bạn chỉ cần URL tunnel HTTPS mà raytunnel cung cấp. Token chỉ liên quan đến bước xác thực WebSocket giữa Kaggle/Colab worker và raytunnel server.

Raytunnel là **tunnel trong suốt** — toàn bộ HTTP traffic được chuyển tiếp nguyên vẹn đến app của bạn đang chạy trên remote. Raytunnel không tự cung cấp bất kỳ endpoint nghiệp vụ nào.

Endpoint nào có thể gọi hoàn toàn phụ thuộc vào **web app bạn đang chạy** trên Kaggle/Colab (FastAPI, Gradio, Flask, v.v.):

```python
import requests

# URL do raytunnel cung cấp, nhưng /your-endpoint là do app của bạn định nghĩa
BASE_URL = "https://my-worker.s.yourdomain.com"

response = requests.post(f"{BASE_URL}/your-endpoint", json={"key": "value"})
print(response.json())
```

Ví dụ nếu app của bạn là một FastAPI server expose `/predict`:

```python
# Trên remote (Kaggle) — app FastAPI của bạn
# GET /health  →  {"status": "ok"}
# POST /predict  →  {"result": ...}

# Trên máy local — gọi qua tunnel bình thường
response = requests.get(f"{BASE_URL}/health")
response = requests.post(f"{BASE_URL}/predict", json={"data": [1, 2, 3]})
```


Với WebSocket:

```python
import asyncio, websockets

async def stream():
    async with websockets.connect("wss://my-worker.s.yourdomain.com/ws") as ws:
        await ws.send("hello")
        msg = await ws.recv()
        print(msg)

asyncio.run(stream())
```

---

### 🔑 Kết nối SSH Terminal

Sau khi client in ra SSH Command, copy private key từ remote về máy local trước:

```bash
# 1. Copy private key từ remote về máy local qua SCP
scp -i ~/.ssh/raytunnel_id_ed25519 -P 2200 \
    root@s.yourdomain.com:~/.ssh/raytunnel_id_ed25519 \
    ~/raytunnel_id_ed25519

# 2. Set quyền đúng cho key
chmod 600 ~/raytunnel_id_ed25519
```

Hoặc nếu đang dùng Kaggle Notebook, lấy key bằng Python:

```python
# Chạy trong Kaggle cell để in ra private key
with open("/root/.ssh/raytunnel_id_ed25519") as f:
    print(f.read())
# → Copy nội dung, paste vào file ~/raytunnel_id_ed25519 trên máy local
```

Sau đó SSH vào:

```bash
ssh -i ~/raytunnel_id_ed25519 -p 2200 root@s.yourdomain.com
```

Thêm vào `~/.ssh/config` để gõ lệnh ngắn hơn:

```sshconfig
Host kaggle-worker
    HostName       s.yourdomain.com
    Port           2200
    User           root
    IdentityFile   ~/raytunnel_id_ed25519
    StrictHostKeyChecking no
```

```bash
# Sau đó chỉ cần:
ssh kaggle-worker
```

---

### 💻 Kết nối VS Code Remote SSH

1. Cài extension **Remote - SSH** trong VS Code.
2. Thêm config SSH như trên vào `~/.ssh/config`.
3. Nhấn `Ctrl+Shift+P` → **Remote-SSH: Connect to Host** → chọn `kaggle-worker`.
4. VS Code sẽ mở một cửa sổ editor hoàn toàn chạy trên remote instance — có thể duyệt file, chỉnh sửa code, dùng terminal như trên máy local.

---

### 📁 Truyền File qua SCP

```bash
# Upload file từ máy local lên remote
scp -i ~/raytunnel_id_ed25519 -P 2200 \
    ./local_file.wav \
    root@s.yourdomain.com:/kaggle/working/

# Download file từ remote về máy local
scp -i ~/raytunnel_id_ed25519 -P 2200 \
    root@s.yourdomain.com:/kaggle/working/output.wav \
    ./output.wav
```

Hoặc dùng `rsync` để đồng bộ thư mục:

```bash
rsync -avz -e "ssh -i ~/raytunnel_id_ed25519 -p 2200" \
    ./local_dir/ \
    root@s.yourdomain.com:/kaggle/working/
```
