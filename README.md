# Distributed Facebook Page Management System

Hệ thống xử lý sự kiện thời gian thực từ Facebook Webhook, phân tích nội dung bằng AI (Gemini), và tự động ra quyết định xử lý comment/message.

## Kiến trúc

```
Facebook Webhook
      ↓
webhook-service (port 3001)
  - Xác thực chữ ký (HMAC SHA-256)
  - Normalize payload
  - Publish → Kafka topic: raw_events
      ↓
   Apache Kafka
      ↓
core-service (consumer)
  - Kiểm tra blacklist
  - Phát hiện spam
  - Phân tích AI (Gemini) → intent + sentiment
  - Ra quyết định: hide / auto_reply / log_only
  - Lưu trạng thái → PostgreSQL
      ↓
  Kafka topics: send_failed / dead_letter
```

## Yêu cầu

- [Node.js](https://nodejs.org/) >= 18
- [Docker Desktop](https://www.docker.com/products/docker-desktop/)
- Gemini API key — lấy tại https://aistudio.google.com/app/apikey
- (Tùy chọn) Facebook App để nhận webhook thật

---

## Cài đặt

### 1. Clone và cài dependencies

```bash
# Cài dependencies cho webhook-service
cd webhook-service
npm install

# Cài dependencies cho core-service
cd ../core-service
npm install
```

### 2. Cấu hình biến môi trường

**`webhook-service/.env`**
```env
PORT=3001
FB_APP_SECRET=<Facebook App Secret>
FB_VERIFY_TOKEN=<Token tự đặt để verify webhook>
FB_PAGE_ID=<ID của Facebook Page>
FB_PAGE_TOKEN=<Page Access Token>
KAFKA_BROKER=localhost:9092
```

**`core-service/.env`**
```env
KAFKA_BROKER=localhost:9092
DB_HOST=localhost
DB_PORT=5432
DB_NAME=events_db
DB_USER=admin
DB_PASSWORD=secret
GEMINI_API_KEY=<Gemini API Key>
GEMINI_MODEL=gemini-1.5-flash
```

> **Lưu ý:** `DB_USER`, `DB_PASSWORD`, `DB_NAME` phải khớp với cấu hình trong `docker-compose.yml`.

---

## Chạy project

### Bước 1 — Khởi động Kafka và PostgreSQL

```bash
docker-compose up -d
```

Kiểm tra các container đã chạy:
```bash
docker-compose ps
```

Chờ khoảng 15-20 giây để Kafka khởi động hoàn toàn trước khi chạy các service.

### Bước 2 — Chạy core-service

Mở terminal mới:
```bash
cd core-service
npm start
```

Kết quả mong đợi:
```
DB initialized
[ConsumerGroup] Consumer has joined the group ...
Core service consumer started, listening on raw_events...
```

### Bước 3 — Chạy webhook-service

Mở terminal mới:
```bash
cd webhook-service
npm start
```

Kết quả mong đợi:
```
Webhook service running on :3001
```

---

## Test

### Gửi test event thủ công vào Kafka

Không cần Facebook thật, dùng test producer để mô phỏng event:

```bash
cd webhook-service
node lib/test_producer.js
```

Sau đó quan sát terminal của **core-service** — sẽ thấy log xử lý:
```
Decision for event test_001: auto_reply
Auto-reply with template "price" for event test_001
```

### Đăng ký nhận webhook từ Facebook (tùy chọn)

Sau khi webhook-service đang chạy và đã expose ra internet (dùng [ngrok](https://ngrok.com/) hoặc tương tự):

```bash
cd webhook-service
npm run subscribe
```

---

## Cấu trúc thư mục

```
├── docker-compose.yml          # Kafka, Zookeeper, PostgreSQL
├── webhook-service/
│   ├── index.js                # Entry point, Express server port 3001
│   ├── routes/
│   │   └── webhook.js          # GET /webhook (verify) + POST /webhook (nhận event)
│   ├── lib/
│   │   ├── kafka.js            # Kafka producer
│   │   ├── topic.js            # Tạo Kafka topics
│   │   └── test_producer.js    # Gửi event giả để test
│   └── scripts/
│       └── subscribe.js        # Đăng ký webhook với Facebook
└── core-service/
    ├── index.js                # Entry point, khởi động consumer
    ├── consumers/
    │   └── raw_event.js        # Xử lý event: spam check, AI, decision
    └── lib/
        ├── ai.js               # Gọi Gemini API, retry logic, fallback
        ├── kafka.js            # Kafka producer (publish send_failed, dead_letter)
        └── db.js               # PostgreSQL: lưu trạng thái, blacklist
```

---

## Luồng xử lý event

```
Event nhận được
    │
    ├─ User bị blacklist? → Bỏ qua (skipped_blacklist)
    │
    ├─ Hard spam (link + lặp nội dung)?
    │       ├─ Spam >= 3 lần/24h → Thêm vào blacklist
    │       └─ Lần đầu → Ẩn + đưa vào dead_letter (admin review)
    │
    ├─ Spam nhẹ (link hoặc lặp hoặc emoji quá nhiều)?
    │       └─ Ẩn comment (hide)
    │
    └─ Bình thường → Gọi Gemini AI
            ├─ intent=hỏi_giá → auto_reply (template: price)
            ├─ intent=khiếu_nại + sentiment=tiêu_cực → auto_reply (template: support)
            └─ Còn lại → log_only
```

### Trạng thái event trong database

| Trạng thái | Ý nghĩa |
|---|---|
| `processing` | Đang xử lý |
| `processed` | Xử lý thành công |
| `failed` | Xử lý thất bại, đã đẩy vào `send_failed` |
| `skipped_blacklist` | User bị blacklist |
| `blacklisted` | Event bị đánh dấu do user spam nhiều lần |
| `hidden_queued` | Spam, đã ẩn và đưa vào hàng chờ review |

---

## Kafka Topics

| Topic | Mô tả |
|---|---|
| `raw_events` | Event thô từ Facebook, webhook-service publish vào đây |
| `send_failed` | Event xử lý thất bại, chờ retry |
| `dead_letter` | Spam nặng hoặc link độc hại, chờ admin review thủ công |

---

## Xem dữ liệu trong PostgreSQL

```bash
# Kết nối vào PostgreSQL
docker exec -it <postgres_container_id> psql -U admin -d events_db

# Xem trạng thái các event
SELECT event_id, status, updated_at FROM events ORDER BY updated_at DESC;

# Xem danh sách blacklist
SELECT * FROM blacklist;
```

---

## Troubleshooting

**Lỗi `There is no leader for this topic-partition`**
Kafka đang khởi động, chờ thêm 15-20 giây rồi thử lại.

**Lỗi `Gemini API 429 - quota exhausted`**
Free tier đã hết quota. Tạo API key mới tại https://aistudio.google.com/app/apikey hoặc đợi quota reset (thường reset theo ngày/phút tùy loại).

**Lỗi `connect ECONNREFUSED localhost:9092`**
Kafka chưa chạy. Kiểm tra `docker-compose up -d` đã chạy thành công chưa.

**Lỗi `connect ECONNREFUSED localhost:5432`**
PostgreSQL chưa chạy. Kiểm tra tương tự.
