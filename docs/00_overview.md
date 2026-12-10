# AirPulse — Kiến trúc Tổng quan (`00_overview.md`)

> **Bài toán:** Dự báo PM2.5 (µg/m³) 24 giờ tới tại Hà Nội (CAMS Bias Correction)  
> **Quy mô:** 8 tuần · 1 người · Chi phí 0 đồng  
> **Hạ tầng:** PostgreSQL (Neon) · GitHub Actions · FastAPI (Render) · Telegram Bot  
> **Tài liệu liên quan:** Chi tiết DTO, Python `Protocol`, Data Contract và Bảng Xử lý Lỗi nằm tại [`contracts.md`](./contracts.md).

**Nguyên tắc nền tảng (Modular Monolith):** Toàn bộ hệ thống nằm trong một ứng dụng Python duy nhất và một cơ sở dữ liệu PostgreSQL (Neon), chia thành **8 module độc lập** giao tiếp qua interface có type hint (`Protocol`) và registry là bảng Postgres.  
*Vì sao:* Đạt được tính tách biệt và dễ bảo trì như hệ thống lớn mà vẫn giữ chi phí 0 đồng, phù hợp tiến độ 8 tuần của 1 người (không cần microservice, message queue, Kubernetes, Kafka, Airflow, MLflow server hay feature store).

---

## 1. Danh sách Module & Đồ thị Phụ thuộc

Hệ thống gồm **8 module** có ranh giới trách nhiệm và quyền sở hữu dữ liệu tách biệt. Không có vòng lặp phụ thuộc (**DAG thuần**).

| # | Module | Trách nhiệm (1–2 câu) | Sở hữu bảng (chỉ module này được ghi & chạy SQL) | Cung cấp Interface | Phụ thuộc Interface của module khác |
|---|---|---|---|---|---|
| 1 | `observation` (Thu thập & Lưu trữ) | Kéo dữ liệu OpenAQ, Open-Meteo, WAQI; kiểm tra Data Contract & QA; chuẩn hóa UTC, đóng dấu `forecast_made_at_utc`, đẩy độ tươi trạm và lưu cả bản gốc lẫn bản sạch. | `raw_payloads`, `stations`, `sensors`, `observations`, `external_forecasts` | `ObservationRepository`, `ExternalForecastRepository` | `MonitoringRecorder` |
| 2 | `feature` (Tạo đặc trưng) | Xây lưới giờ liên tục (chống sai lệch `LAG` khi thiếu giờ) và tạo ma trận đặc trưng không rò rỉ (anti-leakage) cho từng horizon `h = 1..24`. | `feature_snapshots` (cache tùy chọn) | `FeatureProvider` | `ObservationRepository`, `ExternalForecastRepository`, `MonitoringRecorder` |
| 3 | `model_registry` (Quản lý phiên bản) | Lưu trữ metadata, phiên bản, kết quả kiểm định, artifact (24 model con) và quản lý chuyển trạng thái vòng đời model atomic. | `models`, `model_validations`, `model_artifacts` | `ModelRegistry` | *(Không phụ thuộc module nghiệp vụ nào)* |
| 4 | `training` (Huấn luyện) | Huấn luyện độc lập 24 model (`h = 1..24`) cùng 3 baseline bằng walk-forward CV, chấm Promotion Gate, ghi kết quả kiểm định và quyết định promote hoặc reject. | `training_runs` | `TrainingRunner` | `FeatureProvider`, `ObservationRepository`, `ModelRegistry`, `MonitoringRecorder` |
| 5 | `forecast` (Suy luận & Dịch vụ) | Chạy batch inference hàng giờ bằng model `production`, lưu dự báo 24h theo trạm (kèm `cams_raw` và mức độ tin cậy) để cung cấp cho tầng phục vụ. | `forecasts` | `InferenceRunner`, `ForecastService` | `FeatureProvider`, `ExternalForecastRepository`, `ModelRegistry`, `DataQualityHealthService`, `MonitoringRecorder` |
| 6 | `evaluation` (Đánh giá live) | Đối chiếu dự báo đã phát hành với số đo thực tế khi giờ mục tiêu trôi qua; tính MAE/RMSE live của model so với 3 baseline theo từng horizon. | `live_metrics` | `EvaluationService` | `ForecastService`, `ObservationRepository`, `ModelRegistry`, `MonitoringRecorder` |
| 7 | `monitoring` (Giám sát & QA) | Nhận sự kiện chạy pipeline, vi phạm Data Contract và độ tươi trạm (push qua `MonitoringRecorder`); tổng hợp sức khỏe hệ thống và gửi cảnh báo lỗi. | `pipeline_runs`, `data_quality_events`, `station_health_state`, `alerts` | `MonitoringRecorder`, `DataQualityHealthService` | *(Không phụ thuộc module nào khác)* |
| 8 | `serving` (API & Telegram Bot) | Tiếp nhận yêu cầu HTTP (FastAPI) và webhook Telegram, chống trùng `update_id`, định dạng JSON/tin nhắn khuyến nghị gửi người dùng cuối. | `telegram_updates`, `bot_subscriptions` | HTTP endpoints, Telegram webhook handler | `ForecastService`, `EvaluationService`, `ModelRegistry`, `DataQualityHealthService`, `MonitoringRecorder` |

### Các quyết định thiết kế chính & Vì sao

- **Tách `training`, `forecast`, `model_registry`, `evaluation` thành 4 module** thay vì gộp chung 1 module ML: Lỗi khi huấn luyện không thể làm sập dự báo đang chạy, và mỗi phần có chu kỳ chạy, dữ liệu sở hữu khác nhau.
- **Đảo ngược phụ thuộc (push) cho `monitoring`:** Thay vì `monitoring` tự đọc bảng `observations` hay `forecasts` (sẽ vi phạm quyền sở hữu bảng hoặc tạo vòng lặp `observation ↔ monitoring`), mọi module đẩy sự kiện job, lỗi QA và mốc dữ liệu mới nhất (`record_station_freshness`) vào `MonitoringRecorder`. `monitoring` tự duy trì bảng `ops.station_health_state` để phục vụ `DataQualityHealthService` với **0 phụ thuộc ngược**.
- **Gom danh mục trạm (`stations`, `sensors`) vào `observation`** thay vì tách thêm module thứ 9: Tránh chia nhỏ quá mức với quy mô 1 người, trong khi mọi bảng vẫn gắn `station_id` để không lệ thuộc riêng trạm Nhân Chính.

### Hình 1. Đồ thị phụ thuộc giữa 8 Module (DAG thuần)

```mermaid
flowchart TD
    serving["serving (FastAPI + Telegram Bot)<br/>Owns: telegram_updates, bot_subscriptions"]
    evaluation["evaluation (Đánh giá live)<br/>Owns: live_metrics"]
    forecast["forecast (Inference + Service)<br/>Owns: forecasts"]
    training["training (Offline / Định kỳ)<br/>Owns: training_runs"]
    feature["feature (Lưới giờ + Đặc trưng)<br/>Owns: feature_snapshots"]
    observation["observation (Ingest + QA)<br/>Owns: raw_payloads, stations, sensors,<br/>observations, external_forecasts"]
    registry["model_registry (0 phụ thuộc)<br/>Owns: models, model_validations, model_artifacts"]
    monitoring["monitoring (0 phụ thuộc)<br/>Owns: pipeline_runs, data_quality_events,<br/>station_health_state, alerts"]

    serving -->|EvaluationService| evaluation
    serving -->|ForecastService| forecast
    serving -->|ModelRegistry| registry
    serving -->|DataQualityHealthService| monitoring

    evaluation -->|ForecastService| forecast
    evaluation -->|ObservationRepository| observation
    evaluation -->|ModelRegistry| registry

    forecast -->|FeatureProvider| feature
    forecast -->|ExternalForecastRepository| observation
    forecast -->|ModelRegistry| registry
    forecast -->|DataQualityHealthService| monitoring

    training -->|FeatureProvider| feature
    training -->|ObservationRepository| observation
    training -->|"ModelRegistry (register / validate / promote)"| registry

    feature -->|"ObservationRepository &<br/>ExternalForecastRepository"| observation

    observation -.->|"MonitoringRecorder (push log, QA, freshness)"| monitoring
    feature -.->|MonitoringRecorder| monitoring
    training -.->|MonitoringRecorder| monitoring
    forecast -.->|MonitoringRecorder| monitoring
    evaluation -.->|MonitoringRecorder| monitoring
    serving -.->|MonitoringRecorder| monitoring
```

*Ghi chú:* Nét liền là phụ thuộc nghiệp vụ (đọc dữ liệu / quản lý model / đọc sức khỏe); nét đứt là cross-cutting push sự kiện từ 6 module (`observation`, `feature`, `training`, `forecast`, `evaluation`, `serving`) vào `MonitoringRecorder`.

---

## 2. Tách biệt Kiến trúc Logic và Kiến trúc Vật lý

### 2.1. Kiến trúc Logic (phần mềm & giao tiếp)

Mọi luồng đọc/ghi đi theo mô hình phân lớp nội bộ từng module:

```text
Caller (VD: Telegram Bot) ──► Service / Interface (ForecastService) ──► Repository nội bộ (ForecastRepository) ──► PostgreSQL
```

- **Quy tắc sở hữu bảng (Table Ownership Rule):** Mỗi bảng trong PostgreSQL thuộc về **duy nhất 1 module**. Chỉ Repository của module sở hữu mới được thực thi SQL (`SELECT` / `INSERT` / `UPDATE` / `DELETE`) lên bảng đó.
- **Quy tắc giao tiếp liên module:** Module A muốn đọc dữ liệu thuộc module B bắt buộc gọi qua interface Python (`Protocol`) của module B (ví dụ `evaluation` gọi `ObservationRepository.get_observations(...)`, không tự viết SQL `JOIN` vào bảng `observations`).

*Vì sao:* Khi đổi cấu trúc bảng `forecasts` hay `observations` (thêm cột, đổi khóa), chỉ cần sửa duy nhất 1 Repository sở hữu nó mà không làm vỡ code của Bot, API hay Evaluation.

### 2.2. Kiến trúc Vật lý (tổ chức lưu trữ trên PostgreSQL Neon)

Schema Postgres chỉ là **ngăn phân nhóm quản trị vật lý** (sao lưu, phân quyền), **không** đồng nhất 1–1 với module phần mềm.

| Schema vật lý | Tên bảng | Module sở hữu (duy nhất được ghi & chạy SQL) | Repository truy cập | Mục đích lưu trữ |
|---|---|---|---|---|
| `raw` | `raw_payloads` | `observation` | `ObservationRepository` | JSON nguyên bản từ API để tái xử lý khi đổi luật QA |
| `core` | `stations`, `sensors` | `observation` | `ObservationRepository` | Danh mục trạm (Nhân Chính, Dragon, watchlist) & cảm biến |
| `core` | `observations` | `observation` | `ObservationRepository` | Số đo thực tế chuẩn hóa (dạng dọc, kèm tập cờ QA & đơn vị) |
| `core` | `external_forecasts` | `observation` | `ExternalForecastRepository` | Dự báo CAMS + thời tiết kèm `forecast_made_at_utc` & `is_backfill` |
| `core` | `feature_snapshots` | `feature` | `FeatureRepository` | Cache tập feature theo `as_of_utc` và `feature_schema_version` |
| `ml` | `models` | `model_registry` | `ModelRegistryRepository` | Danh mục phiên bản model, trạng thái, hyperparameters |
| `ml` | `model_validations` | `model_registry` | `ModelRegistryRepository` | Kết quả kiểm định offline (model vs baseline) trước promote |
| `ml` | `model_artifacts` | `model_registry` | `ModelRegistryRepository` | Artifact 24 sub-model (`h = 1..24`) & checksum SHA-256 |
| `ml` | `training_runs` | `training` | `TrainingRunRepository` | Lịch sử chạy train, cấu hình task, khoảng dữ liệu, lỗi |
| `app` | `forecasts` | `forecast` | `ForecastRepository` | Kết quả dự báo PM2.5 cho `h = 1..24` gắn `model_version_id` & `cams_raw` |
| `app` | `telegram_updates`, `bot_subscriptions` | `serving` | `BotStateRepository` | Chống trùng `update_id` webhook & danh sách người nhận tin |
| `ops` | `live_metrics` | `evaluation` | `LiveMetricRepository` | MAE/RMSE live theo trạm, horizon, model và 3 baseline |
| `ops` | `pipeline_runs`, `data_quality_events`, `station_health_state`, `alerts` | `monitoring` | `MonitoringRepository` | Nhật ký job, vi phạm contract, độ tươi mới nhất từng trạm và cảnh báo |

*Vì sao một schema chứa bảng của nhiều module (và ngược lại):* Ví dụ `observation` sở hữu cả `raw.raw_payloads` lẫn `core.observations`, còn schema `ml` chứa bảng của cả `model_registry` và `training` — phân biệt rạch ròi ranh giới lưu trữ vật lý trong DB với ranh giới nghiệp vụ trong code. *(Lưu ý triển khai: khi sang Tuần 1 tạo `sql/*/schema.sql`, cần đồng bộ tên thư mục SQL theo 5 schema vật lý này.)*

---

## 3. Tách Training & Inference + Vòng đời Model

### 3.1. Tách biệt luồng chạy

| Khía cạnh | Training Pipeline (`training`) | Inference Pipeline (`forecast`) |
|---|---|---|
| **Mục tiêu** | Huấn luyện & kiểm định bản model mới | Tạo dự báo PM2.5 cho 24h tiếp theo |
| **Tần suất** | Định kỳ chậm (tuần / thủ công) | Hàng giờ (batch inference) |
| **Quyền ghi** | Ghi `training_runs`; gọi `ModelRegistry` để đăng ký, ghi kiểm định, promote | Chỉ ghi bảng `forecasts` |
| **Ảnh hưởng người dùng** | Không ảnh hưởng trực tiếp tới dự báo đang phục vụ | Cung cấp dữ liệu mới nhất mà API/Bot sẽ đọc |

*Vì sao tách hoàn toàn:* Training dễ lỗi hơn (đổi mùa ô nhiễm, ngoại lệ số học, hết RAM/timeout); tách riêng giúp người dùng luôn nhận được dự báo đều đặn từ model ổn định.

### 3.2. Vòng đời Model (State Machine)

```mermaid
stateDiagram-v2
    [*] --> candidate : register_candidate() (24 sub-model)
    candidate --> validated : record_validation(passed=True) — Đạt 4 tiêu chí Gate
    candidate --> rejected : record_validation(passed=False) — Fail sanity / thua baseline hoặc prod
    validated --> production : promote_to_production() (1 transaction, bản cũ -> archived)
    production --> archived : Bản mới thay thế
    archived --> production : rollback_to_version() (1 transaction, < 1 giây)
```

- **Ràng buộc bất biến:** Tại mọi thời điểm, mỗi cặp `(station_id, task_id)` chỉ tồn tại **tối đa 1 bản** ở trạng thái `production` (partial unique index trong Postgres). *Vì sao:* Loại bỏ hoàn toàn khả năng inference chọn nhầm giữa 2 model cùng active.
- **Luồng gọi đầy đủ trong `TrainingRunner`:**
  1. Train 24 sub-model → gọi `ModelRegistry.register_candidate(metadata, artifact_bytes)` → trạng thái `candidate`.
  2. Chạy đánh giá 4 tiêu chí Promotion Gate → gọi `ModelRegistry.record_validation(model_version_id, passed, report, reason)` → ghi bảng `ml.model_validations` và chuyển sang `validated` (nếu `passed=True`) hoặc `rejected` (nếu `passed=False`).
  3. Nếu `validated` → gọi `ModelRegistry.promote_to_production(model_version_id, reason)` → chuyển `validated → production` và bản `production` cũ (nếu có) sang `archived` trong **1 transaction**.

### 3.3. Tiêu chí lên `production` (Promotion Gate)

Một bản `candidate` chỉ được `record_validation(passed=True)` để chuyển `validated → production` khi thỏa đồng thời **4 điều kiện** trên cùng tập đánh giá theo thời gian (walk-forward CV / holdout cuối, khớp trạm và khớp khoảng ngày):

1. **Toàn vẹn kỹ thuật (Sanity Check):** Đủ 24 model con (`h = 1..24`), checksum hợp lệ, không sinh `NaN`/`Inf` hay PM2.5 âm trên tập smoke test.
2. **Thắng cả 3 baseline:** MAE trung bình trên `h = 1..24` nhỏ hơn cả `naive`, `seasonal_naive` và CAMS gốc; đồng thời thắng CAMS gốc ở tối thiểu 75% số horizon (`≥ 18/24` giờ).
3. **Không thoái lui so với `production` hiện tại** *(bỏ qua ở lần train đầu tiên)*: MAE trung bình mới `≤` MAE bản `production` hiện tại trên cùng tập test, và không có horizon nào xấu đi quá 10%.
4. **Tương thích schema:** `feature_schema_version` của model khớp với phiên bản `FeatureProvider` đang chạy.

*Vì sao so sánh trên cùng tập đánh giá:* Đánh giá khác khoảng ngày sẽ bị lệch theo mùa ô nhiễm Hà Nội (mùa đông cao hơn mùa hè), khiến việc so sánh MAE mất ý nghĩa.

### 3.4. Cách Inference chọn Model, Cold-start, Rollback & Đánh giá Live Baseline

- **Inference chọn model:** `InferenceRunner` gọi `ModelRegistry.get_production_model(station_id, task_id)`, tải artifact đúng `model_version_id` và lưu kèm ID này vào từng dòng dự báo. *Vì sao:* Không hardcode tên file, mọi dự báo đều truy vết được do phiên bản nào sinh ra để phục vụ `evaluation`.
- **Trạng thái chưa có model `production` (Cold-start / lần train đầu trượt Gate):**
  - Trước khi có model đầu tiên vượt qua Promotion Gate (hoặc nếu lần train đầu không đạt ngưỡng `≥ 18/24` horizon), `get_production_model(...)` sẽ ném `NoProductionModelError`.
  - `InferenceRunner` **bắt tường minh** `NoProductionModelError` thay vì để cron job crash mỗi giờ; hành xử cụ thể (trả unavailable hay fallback sang CAMS gốc gắn cờ riêng) áp dụng thống nhất theo quyết định tại **Câu hỏi mở #4**.
- **Rollback:** Gọi `ModelRegistry.rollback_to_version(...)` để chuyển bản lỗi sang `archived` và đưa bản `archived` mục tiêu về `production` trong **1 transaction Postgres** (artifact cũ vẫn được giữ nguyên). *Vì sao:* Khôi phục trong vài giây mà không cần train lại.
- **Khi Training lỗi (crash, NaN hoặc fail Promotion Gate):** `training_runs` ghi trạng thái `failed`/`rejected` kèm nguyên nhân; model `production` hiện tại **không hề bị sửa hay ghi đè**; inference hàng giờ tiếp tục chạy bình thường bằng model cũ; `MonitoringRecorder` ghi log và gửi cảnh báo cho dev.
- **Tính 3 baseline cho đánh giá live (`evaluation`):**
  - `cams_raw`: Đã được `forecast` ghi cố định vào từng `ForecastPoint.cams_raw` ngay tại thời điểm phát dự báo `issued_at_utc`.
  - `naive` (PM2.5 thực đo gần nhất tính đến `issued_at_utc`) và `seasonal_naive` (PM2.5 thực đo tại `target_at_utc - 24h`, chỉ lấy khi `ts_utc <= issued_at_utc`): Do module **`evaluation`** (`EvaluationService`) tính khi giờ mục tiêu trôi qua bằng cách gọi `ObservationRepository.get_observations(..., end_utc=bundle.issued_at_utc)` để chặn tuyệt đối rò rỉ tương lai. *(Ghi chú: vì OpenAQ có cửa sổ kéo bù 48h, nếu muốn loại cả bản ghi về muộn sau `issued_at_utc`, có thể lọc thêm theo `ingested_at_utc <= issued_at_utc` ở tầng data design.)*

### 3.5. Giới hạn Anti-Leakage khi Backfill Lịch sử (Đã kiểm chứng API)

Để huấn luyện mô hình ban đầu cần ~17 tháng lịch sử, nhưng `forecast_made_at_utc` thực tế chỉ có từ ngày hệ thống bắt đầu chạy cron thu live. Kết quả kiểm thử trực tiếp API Open-Meteo trên dữ liệu 17 tháng trước cho thấy:

- **Thời tiết (`temperature_2m`, gió, độ ẩm, mưa):** Open-Meteo **có** endpoint `previous-runs-api.open-meteo.com/v1/forecast` (hỗ trợ hậu tố `_previous_day1`, ...) lưu các lần chạy dự báo trước → khi backfill thời tiết, ưu tiên dùng `previous-runs-api` để sát điều kiện thực tế lúc phát dự báo.
- **Chất lượng không khí CAMS (`pm2_5`):** Open-Meteo **không lưu lịch sử các lần chạy trước** cho Air Quality (`previous-runs-api.../v1/air-quality` trả `404`, còn `pm2_5_previous_day1` trả toàn `null`). Endpoint `air-quality-api` với `start_date`/`end_date` chỉ trả chuỗi CAMS lưu trữ từ lần chạy/đồng hóa mới nhất, **không phải** dự báo đúng như tại thời điểm `t` phát ra cho `t+h`.

**Quy định xử lý & ghi nhận giới hạn:**
1. Mọi dòng CAMS kéo hồi tố trong `core.external_forecasts` bắt buộc gắn cờ `is_backfill = True` để tách bạch hoàn toàn với snapshot thu live (`is_backfill = False`, có `forecast_made_at_utc` thật).
2. Thừa nhận tường minh trong thiết kế và báo cáo: MAE offline (walk-forward CV) trên dữ liệu backfill có thể **hơi lạc quan** do đầu vào CAMS sạch hơn thực tế.
3. Thước đo thành công thật sự của AirPulse là **`ops.live_metrics`** — đánh giá trên các dự báo được phát hành hoàn toàn từ snapshot live thu theo thời gian thực.

---

## 4. Câu hỏi mở (5 Quyết định chưa chốt để sinh viên tự chọn)

Các quyết định sau không làm thay đổi kiến trúc tổng thể nhưng ảnh hưởng chi tiết triển khai; sinh viên cân nhắc ưu/nhược điểm để tự chốt trước khi code.  
> **Ưu tiên chốt trước:** **Câu 2** (`sensor_id`) và **Câu 4** (chính sách fallback) ảnh hưởng trực tiếp tới ERD trong `01_data_design.md` tuần này nên cần chốt trước tiên.

| # | Quyết định cần chốt | Phương án A (Ưu / Nhược) | Phương án B (Ưu / Nhược) | Gợi ý tiêu chí chọn |
|---|---|---|---|---|
| **1** | Telegram Bot gọi qua HTTP API (FastAPI) hay gọi thẳng `ForecastService`? | **Gọi thẳng `ForecastService`** (in-process trong cùng app FastAPI)<br>• *Ưu:* Nhanh, 0 độ trễ mạng nội bộ, không lo tự gọi lại mình lúc Render cold-start.<br>• *Nhược:* Nếu sau này tách Bot sang tiến trình khác phải đổi adapter gọi HTTP. | **Gọi qua HTTP API (`/predict/...`)**<br>• *Ưu:* Ép Bot dùng đúng hợp đồng API công khai như mọi client tương lai (dashboard).<br>• *Nhược:* Thêm một vòng HTTP thừa trong cùng server Render free, dễ dính timeout khi ngủ dậy. | Nếu giữ Bot chung tiến trình FastAPI trên Render free, PA A gọn và ổn định hơn nhưng vẫn giữ sạch kiến trúc vì Bot chỉ gọi `ForecastService`, không chạm DB. |
| **2** *(Chốt sớm cho ERD)* | Bảng `observations` định danh theo `sensor_id` hay `(station_id, variable_id)`? | **Định danh theo `sensor_id`**<br>• *Ưu:* Khớp 1–1 với OpenAQ v3 (khi 1 trạm có 2 cảm biến PM2.5 hoặc thay cảm biến mới không bị ghi đè dữ liệu cũ).<br>• *Nhược:* WAQI không có `sensor_id` thật (phải tạo ID ảo); query theo biến cần join bảng `sensors`. | **Định danh theo `(station_id, variable_id, source)`**<br>• *Ưu:* Query cho feature và evaluation cực gọn, thống nhất giữa OpenAQ và WAQI.<br>• *Nhược:* Khi OpenAQ đổi cảm biến mới ở cùng trạm, khó phân biệt vết đứt gãy thiết bị nếu không thêm cột `sensor_id` phụ. | Nếu muốn sát thực tế thiết bị & bảo vệ đồ án về chất lượng dữ liệu tốt hơn, chọn PA A (hoặc dùng PA B nhưng giữ `sensor_id` là cột bắt buộc). |
| **3** | Lưu artifact model (24 file RidgeCV/LightGBM) ở đâu với chi phí 0 đồng? | **Lưu trực tiếp trong cột `BYTEA`** của bảng `model_artifacts` trên Postgres (Neon)<br>• *Ưu:* Một nơi quản lý duy nhất, atomic transaction cùng metadata, 24 RidgeCV chỉ vài chục KB.<br>• *Nhược:* Nếu thêm nhiều bản LightGBM nặng vài chục MB sẽ nhanh tốn hạn mức free Neon (512 MB). | **Lưu trên Object Storage / GitHub Releases**, lưu URL + SHA-256 trong Postgres<br>• *Ưu:* Thoải mái dung lượng cho LightGBM và lịch sử nhiều phiên bản.<br>• *Nhược:* Thêm 1 điểm phụ thuộc mạng/token khi tải artifact; mất tính atomic tự nhiên giữa DB và file. | Với 8 tuần và 24 RidgeCV rất nhẹ, PA A tối giản nhất (kèm chính sách chỉ giữ binary cho 5 bản gần nhất); chuyển sang PA B nếu lưu nhiều model cây lớn. |
| **4** *(Chốt sớm cho ERD)* | Khi **chưa có model `production`** (cold-start / lần train đầu trượt gate) **hoặc** OpenAQ thiếu giờ kéo dài (`> 3h`), batch inference xử lý thế nào? | **Dừng phát dự báo ML cho giờ đó** (trả `unavailable` / giữ dự báo cũ kèm cảnh báo `stale` hoặc thông báo chưa sẵn sàng)<br>• *Ưu:* Trung thực tuyệt đối, không phát số đo kém làm sai lệch điểm `live_metrics` của model.<br>• *Nhược:* Người dùng Telegram không có dự báo mới lúc cold-start hoặc khi trạm nhà nước rớt mạng. | **Fallback sang CAMS gốc** (gắn `data_quality_status = "degraded"`, `model_version_id = "fallback_cams"` hoặc cờ `is_fallback = True`)<br>• *Ưu:* Hệ thống chạy được ngay từ ngày đầu kể cả khi chưa có model ML, người dùng luôn có dự báo tham khảo 24h; tách riêng cờ fallback nên không làm bẩn metric model Ridge.<br>• *Nhược:* Thêm 1 nhánh logic fallback và cần giải thích rõ trên tin nhắn Bot. | Trạm Hà Nội hay mất vài giờ ngắn và giai đoạn đầu có thể chưa pass gate ngay: PA B cho trải nghiệm liên tục hơn miễn là tách riêng cờ fallback khỏi bảng đánh giá model. |
| **5** | Logic tính "khung giờ sạch nhất trong ngày" đặt ở `ForecastService` hay Telegram Bot? | **Đặt ở `ForecastService`** (hàm domain dùng chung trong `forecast`)<br>• *Ưu:* Sau này làm web/dashboard sẽ ra cùng một khuyến nghị nhất quán, dễ unit test tách khỏi Telegram.<br>• *Nhược:* `ForecastBundle` chứa thêm trường nghiệp vụ khuyến nghị (không còn thuần số liệu dự báo). | **Đặt ở `serving`** (tầng định dạng tin nhắn của Bot)<br>• *Ưu:* `forecast` giữ thuần túy vai trò dự báo PM2.5; đổi tiêu chí khung giờ chạy bộ không đụng module `forecast`.<br>• *Nhược:* Nếu thêm kênh mới (API/web) sẽ phải viết lại logic chọn khung giờ sạch. | Nếu coi khuyến nghị là nghiệp vụ lõi của AirPulse (trả luôn qua API), chọn PA A; nếu chỉ là cách diễn đạt riêng cho tin nhắn 6:30 trên Telegram, chọn PA B. |
