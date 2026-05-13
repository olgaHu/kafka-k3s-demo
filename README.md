# Kafka K3s Demo — 電商訂單事件系統

## 1. 架構圖

```
┌─────────────────────────── Docker Compose ──────────────────────────────┐
│                                                                          │
│  ┌─────────────────┐                                                     │
│  │  order-producer │  每 200ms 產生一筆訂單，每秒約 5 筆                  │
│  │  (Spring Boot)  │                                                     │
│  └────────┬────────┘                                                     │
│           │ send(orderId as key, OrderEvent as value)                    │
│           ▼                                                              │
│  ┌─────────────────────────────────────────────────────┐                 │
│  │                    Kafka Broker                     │                 │
│  │              topic: order-created                   │                 │
│  │  ┌──────────┐  ┌──────────┐  ┌──────────┐          │                 │
│  │  │partition0│  │partition1│  │partition2│          │                 │
│  │  └──────────┘  └──────────┘  └──────────┘          │                 │
│  │  (key hash 決定訊息落在哪個 partition)               │                 │
│  └─────────────────────────┬───────────────────────────┘                 │
│           :29092 (內部)     │ :9092 (外部，對 K3s 廣播 HOST_IP)          │
│                            │                                             │
│  ┌─────────────┐  ┌────────┴───────┐  ┌─────────────────┐              │
│  │  Zookeeper  │  │   Kafka UI     │  │   PostgreSQL    │              │
│  │  :2181      │  │   :8090        │  │   :5433         │              │
│  └─────────────┘  └────────────────┘  └─────────────────┘              │
└────────────────────────────┬────────────────────────────────────────────┘
                             │ HOST_IP:9092
          ┌──────────────────┼──────────────────┐
          │                  │                  │
          ▼                  ▼                  ▼
┌─────────────────────────── K3s ─────────────────────────────────────────┐
│                                                                          │
│  ┌──────────────────┐ ┌──────────────────┐ ┌──────────────────┐        │
│  │  kafka-inventory │ │  kafka-payment   │ │kafka-notification│        │
│  │  group-id:       │ │  group-id:       │ │  group-id:       │        │
│  │  inventory-group │ │  payment-group   │ │notification-group│        │
│  │                  │ │                  │ │                  │        │
│  │  replica: 1~3    │ │  replica: 1~3    │ │  replica: 1~3    │        │
│  │  (初始 1)        │ │  (初始 1)        │ │  (初始 1)        │        │
│  └──────────────────┘ └──────────────────┘ └──────────────────┘        │
└──────────────────────────────────────────────────────────────────────────┘
```

**訊息流向：**
Producer → Kafka topic `order-created`（3 partitions）→ 同一筆訊息被三個 Consumer Group 各自獨立消費。每個 Group 的 offset 互不影響，代表三個業務系統都保證收到每一筆訂單。

---

## 2. 核心概念摘要

### Kafka Topic / Partition

**Topic** 是訊息的邏輯分類（本專案是 `order-created`）。一個 Topic 被切成多個 **Partition**，每個 Partition 是一條有序的 append-only log。

```
order-created (topic)
├── partition-0:  [msg0] [msg3] [msg6] ...
├── partition-1:  [msg1] [msg4] [msg7] ...
└── partition-2:  [msg2] [msg5] [msg8] ...
```

- Producer 用 `orderId`（訊息 key）做 hash 決定寫入哪個 partition，同一個 `orderId` 永遠進同一個 partition → **同一張訂單的事件保有順序**。
- Consumer 以 partition 為單位分配，一個 partition 在同一 Consumer Group 裡只能被一個 consumer 消費。

### Consumer Group 的隔離機制

三個 Consumer Group 各自維護一組 **offset**（讀到哪裡的指針），彼此完全獨立：

```
partition-0 的 offset 狀態：
  inventory-group  → offset 1250   ← 各自進度，互不干擾
  payment-group    → offset 1248
  notification-group → offset 1251
```

新訊息進來，三個 Group 都會讀到，相當於一份訊息同時「廣播」給三個業務系統。這是 Kafka 與 RabbitMQ 最大的架構差異之一。

### 為什麼 partition 數 = 同一個 Group 內有意義的最大 replica 數

Kafka 的分配規則：**一個 partition 同時只能被同一 Group 內的一個 consumer 持有**。

| replicas | partition=3 | 說明 |
|---|---|---|
| 1 | 一個 consumer 消費全部 3 partitions | 初始狀態 |
| 2 | 各分到 1~2 個 partition | 平行度提升 |
| 3 | 每人一個 partition | 最大有效並行 |
| 4 | 第 4 個 consumer 拿不到 partition | **閒置，無效** |

> 若要 scale 超過 3，必須先在 Kafka UI 或程式裡增加 partition 數。

### Kafka vs RabbitMQ 核心差異

| 比較項目 | Kafka | RabbitMQ |
|---|---|---|
| 訊息儲存 | 持久化 log，預設保留 7 天 | 消費後即刪除（預設） |
| 多消費者 | 同一訊息可被多個 Group 各自讀取 | 一筆訊息只能被一個 consumer 消費 |
| 順序保證 | partition 內有序 | queue 內有序 |
| 回放訊息 | 可以（調整 offset 重新消費） | 不行（消費後消失） |
| 吞吐量 | 極高（設計用於 log/事件流） | 中等（設計用於任務派發） |
| 適合場景 | 事件流、資料管道、審計 log | 任務佇列、RPC、工作分發 |
| Consumer 模型 | Consumer 主動 poll | Broker 主動 push |

**本專案選 Kafka 的原因：** 同一筆訂單事件需要同時觸發庫存、金流、通知三個系統，且三者進度互不影響 — 這是 Consumer Group 機制的典型應用場景。

---

## 3. 每次重新啟動的完整步驟

### Step 1：確認與設定環境變數

```bash
# 確認目前 IP（重開機後可能改變）
ip addr show | grep "inet " | grep -v "127.0.0.1"
# 或
hostname -I | awk '{print $1}'

# 設定 HOST_IP（本 session 所有指令都需要）
export HOST_IP=192.168.0.18   # ← 換成你的實際 IP

echo "HOST_IP=$HOST_IP"       # 確認有設定
```

### Step 2：啟動 Docker Compose（Zookeeper + Kafka + UI + PostgreSQL + Producer）

```bash
cd ~/DEV/practice/kafka-k3s-demo

# 啟動所有 docker-compose 服務
HOST_IP=$HOST_IP docker compose up -d

# 等待 Kafka 健康（約 30 秒）
docker compose ps
# 確認 kafka 的 STATUS 欄位顯示 "(healthy)"
```

#### 驗證 Docker Compose 正常

```bash
# 確認 topic 已建立
docker exec kafka kafka-topics --bootstrap-server localhost:29092 --list
# 預期：order-created

# 確認 3 個 partition
docker exec kafka kafka-topics --bootstrap-server localhost:29092 \
  --describe --topic order-created
# 預期：PartitionCount: 3

# 確認 producer 持續發送
docker logs --tail 10 order-producer
# 預期：[SENT] orderId=xxx partition=x offset=xxx

# 開啟 Kafka UI
# 瀏覽器：http://$HOST_IP:8090
```

### Step 3：部署三個 Consumer 到 K3s

```bash
# 若是第一次部署（需要 build image + import）
docker save kafka-inventory-service:latest    | sudo k3s ctr images import -
docker save kafka-payment-service:latest      | sudo k3s ctr images import -
docker save kafka-notification-service:latest | sudo k3s ctr images import -

# 套用 deployment（每次啟動都要執行，確保 HOST_IP 正確）
envsubst < k8s/kafka-inventory-deployment.yaml    | kubectl apply -f -
envsubst < k8s/kafka-payment-deployment.yaml      | kubectl apply -f -
envsubst < k8s/kafka-notification-deployment.yaml | kubectl apply -f -
```

> **注意：** `envsubst` 會把 YAML 裡的 `${HOST_IP}` 換成你的實際 IP。  
> 每次重開機 IP 若改變，需重新 apply 才會生效。

#### 驗證 K3s Consumer 正常

```bash
# 確認三個 pod 都 Running
kubectl get pods
# 預期：kafka-inventory-xxx、kafka-payment-xxx、kafka-notification-xxx 均為 Running

# 確認每個 consumer 都在消費
kubectl logs -f deployment/kafka-inventory
# 預期：[INVENTORY] Deducting stock | orderId=xxx productId=PROD-xx qty=x

kubectl logs -f deployment/kafka-payment
# 預期：[PAYMENT] Processing payment | orderId=xxx customerId=CUST-xxx amount=xxx

kubectl logs -f deployment/kafka-notification
# 預期：[NOTIFICATION] Sending notification | orderId=xxx customerId=CUST-xxx
```

### Step 4：確認三個 Consumer Group 的 offset

```bash
# 查看所有 group 的消費進度（lag 應為 0 或接近 0）
for group in inventory-group payment-group notification-group; do
  echo "=== $group ==="
  docker exec kafka kafka-consumer-groups \
    --bootstrap-server localhost:29092 \
    --describe --group $group
done
```

### 完整關閉

```bash
# 移除 K3s deployments
kubectl delete deployment kafka-inventory kafka-payment kafka-notification

# 停止 Docker Compose
docker compose down

# 若要連 volume 一起清除（會刪 PostgreSQL 資料）
docker compose down -v
```

---

## 4. 常見問題排除

### IP 變動怎麼處理

重開機後 `HOST_IP` 可能改變，Consumer 會連到舊 IP 失敗。

```bash
# 1. 確認新 IP
export HOST_IP=$(hostname -I | awk '{print $1}')
echo "New HOST_IP=$HOST_IP"

# 2. 重啟 Docker Compose（讓 Kafka 廣播新 IP）
docker compose down
HOST_IP=$HOST_IP docker compose up -d

# 3. 重新 apply K3s deployment（更新 KAFKA_BOOTSTRAP_SERVERS env var）
envsubst < k8s/kafka-inventory-deployment.yaml    | kubectl apply -f -
envsubst < k8s/kafka-payment-deployment.yaml      | kubectl apply -f -
envsubst < k8s/kafka-notification-deployment.yaml | kubectl apply -f -

# 4. 強制 K3s pods 重啟（讓新 env var 生效）
kubectl rollout restart deployment/kafka-inventory
kubectl rollout restart deployment/kafka-payment
kubectl rollout restart deployment/kafka-notification
```

### Docker 權限錯誤

```
permission denied while trying to connect to the Docker daemon socket
```

```bash
# 將使用者加入 docker group（需重新登入才生效）
sudo usermod -aG docker $USER
newgrp docker   # 或重新登入
```

### Consumer 連不上 Kafka

症狀：K3s pod logs 出現 `Connection refused` 或 `LEADER_NOT_AVAILABLE`。

```bash
# 1. 確認 HOST_IP 和 Kafka advertised listener 一致
docker exec kafka env | grep ADVERTISED
# 應看到 PLAINTEXT_HOST://<你的IP>:9092

# 2. 從 K3s pod 內測試連線
kubectl exec -it deployment/kafka-inventory -- \
  wget -qO- http://$HOST_IP:9092 2>&1 | head -3
# 若 port 不通，檢查防火牆

# 3. 確認 9092 port 開放
ss -tlnp | grep 9092
# 或
sudo ufw status   # 確認 9092 未被封鎖

# 4. 查看 consumer pod 的詳細錯誤
kubectl describe pod -l app=kafka-inventory | grep -A5 Events

# 5. 若 pod 一直 CrashLoopBackOff，查看完整 log
kubectl logs deployment/kafka-inventory --previous
```

### `envsubst` 指令不存在

```bash
# Ubuntu 安裝
sudo apt-get install -y gettext-base
```

### K3s image 找不到（ImagePullBackOff）

```bash
# 確認 image 有 import 進 K3s
sudo k3s ctr images list | grep kafka

# 若沒有，重新 import
docker save kafka-inventory-service:latest | sudo k3s ctr images import -
```

---

## 5. 下一步學習建議

### Consumer Lag 觀察

**Consumer Lag** = 最新訊息的 offset − Consumer 目前讀到的 offset，代表「還有多少訊息沒被消費」。

```bash
# 持續監看 lag（每 3 秒刷新）
watch -n 3 'docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:29092 \
  --describe --group inventory-group'

# 欄位說明：
# CURRENT-OFFSET = consumer 目前讀到這裡
# LOG-END-OFFSET = partition 最新訊息的位置
# LAG            = LOG-END-OFFSET - CURRENT-OFFSET
```

**實驗：** 停掉 consumer（`kubectl scale deployment/kafka-inventory --replicas=0`），觀察 lag 持續增加；重新啟動後，lag 迅速降回 0。

### Scale 測試（partition 上限實驗）

```bash
# Scale 到 3（partition 數上限，每個 pod 分配一個 partition）
kubectl scale deployment/kafka-inventory --replicas=3
kubectl get pods -w   # 等待三個 pod Running

# 觀察 partition 分配
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:29092 \
  --describe --group inventory-group
# PARTITION 0 → pod-A，PARTITION 1 → pod-B，PARTITION 2 → pod-C

# Scale 到 4（超過 partition 數，第 4 個 pod 拿不到 partition）
kubectl scale deployment/kafka-inventory --replicas=4
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:29092 \
  --describe --group inventory-group
# 其中一個 consumer 的三欄 partition/offset/lag 全為 -

# 恢復
kubectl scale deployment/kafka-inventory --replicas=1
```

### Offset 概念深入

```bash
# 從頭重新消費（offset reset）
# 1. 先停掉 consumer
kubectl scale deployment/kafka-inventory --replicas=0

# 2. 重設 offset 到最早
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:29092 \
  --group inventory-group \
  --topic order-created \
  --reset-offsets --to-earliest --execute

# 3. 重啟 consumer，它會從頭消費所有歷史訊息
kubectl scale deployment/kafka-inventory --replicas=1
kubectl logs -f deployment/kafka-inventory
# 觀察：offset 從 0 開始，歷史訊息全部重新處理
```

**延伸問題（自行實驗）：**
- 如果兩個不同的 Consumer Group 都 reset offset，彼此會互相影響嗎？
- `--to-latest`（只消費新訊息）vs `--to-earliest`（從頭消費）的使用場景？
- Kafka 的 `retention.ms` 設定決定訊息保留多久 — 試著把它設短，觀察過期訊息消失的行為。

---

## Port 對照表

| 服務 | Port | 說明 |
|---|---|---|
| Zookeeper | 2181 | Kafka 協調服務 |
| Kafka (內部) | 29092 | Docker 網路內使用 |
| Kafka (外部) | 9092 | K3s consumer 透過 `HOST_IP:9092` 連入 |
| Kafka UI | 8090 | 管理介面 `http://$HOST_IP:8090` |
| PostgreSQL | 5433 | 預留（避開已佔用的 5432） |

## 環境變數

| 變數 | 預設值 | 用途 |
|---|---|---|
| `HOST_IP` | 無（必填） | Kafka 對外廣播 IP，K3s consumer 連線用 |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Consumer/Producer bootstrap 位址 |
| `SERVER_PORT` | `8080` | Consumer 服務 HTTP port |
