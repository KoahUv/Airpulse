# AirPulse — Contracts, Data Contracts & Error Handling (`contracts.md`)

> Tài liệu quy định hợp đồng giao tiếp giữa 8 module (DTO, ngoại lệ, Python `Protocol`), hợp đồng dữ liệu với 3 API nguồn và ma trận xử lý lỗi.  
> Xem bức tranh kiến trúc tổng thể, đồ thị phụ thuộc và vòng đời model tại [`00_overview.md`](./00_overview.md).

---

## 1. Hợp đồng Interface giữa các Module (7 Interface Cốt lõi)

### Quy ước chung bắt buộc

- **Múi giờ:** Mọi `datetime` đi qua interface bắt buộc là **timezone-aware UTC** (`tzinfo == timezone.utc`). *Vì sao:* Chống lệch giờ Việt Nam (`UTC+7`) với OpenAQ/Open-Meteo và tránh lỗi nối chuỗi thời gian.
- **Đơn vị chuẩn:** PM2.5 là `µg/m³`; nhiệt độ `°C`; độ ẩm `%`; tốc độ gió `m/s`; hướng gió `deg`; lượng mưa `mm`. WAQI giữ đơn vị riêng `us_aqi_subindex`. *Vì sao:* Ngăn lỗi trộn lẫn đơn vị giữa các cảm biến và nguồn khác nhau.

| # | Interface | Module cung cấp | Module gọi | Vai trò chính |
|---|---|---|---|---|
| 1 | `ObservationRepository` | `observation` | `feature`, `training`, `evaluation` | Cung cấp chuỗi số đo thực tế (ground truth) và thông tin trạm |
| 2 | `ExternalForecastRepository` | `observation` | `feature`, `forecast` | Cung cấp snapshot dự báo CAMS + thời tiết theo `forecast_made_at_utc` (kèm cờ `is_backfill`) |
| 3 | `FeatureProvider` | `feature` | `training`, `forecast` | Trả về bộ đặc trưng chống rò rỉ trên lưới giờ liên tục |
| 4 | `ModelRegistry` | `model_registry` | `training`, `forecast`, `evaluation`, `serving` | Đăng ký candidate, ghi kết quả kiểm định, promote, rollback và tải model production |
| 5 | `ForecastService` | `forecast` | `serving`, `evaluation` | Đọc dự báo mới nhất (kèm cảnh báo độ tin cậy) và lịch sử dự báo |
| 6 | `DataQualityHealthService` | `monitoring` | `forecast`, `serving` | Trả về trạng thái sức khỏe pipeline và chất lượng dữ liệu gần nhất |
| 7 | `MonitoringRecorder` | `monitoring` | 6 module: `observation`, `feature`, `training`, `forecast`, `evaluation`, `serving` | Ghi nhật ký chạy job, sự kiện vi phạm contract và độ tươi mới nhất của trạm |

### 1.1. Kiểu dữ liệu truyền tải (DTO) & Ngoại lệ chuẩn

```python
from dataclasses import dataclass
from datetime import datetime
from typing import Literal, Protocol, Sequence

# --- Ngoại lệ dùng chung trong contracts ---
class ContractError(Exception): ...
class StationNotFoundError(ContractError): ...
class InsufficientDataError(ContractError): ...
class NoProductionModelError(ContractError): ...
class PromotionGateFailedError(ContractError): ...
class ArtifactCorruptedError(ContractError): ...
class StorageUnavailableError(ContractError): ...

# --- Tập cờ QA (một bản ghi có thể mang nhiều cờ cùng lúc; rỗng = sạch) ---
QAFlag = Literal[
    "low_cost",
    "converted_from_aqi",
    "out_of_range",
    "stale",
    "extreme_aqi",
]

# --- Kiểu dữ liệu truyền tải (DTO) ---
@dataclass(frozen=True)
class ObservationPoint:
    station_id: str
    variable: str                          # VD: "pm25"
    ts_utc: datetime                       # Bắt buộc UTC, làm tròn đầu giờ
    value: float
    unit: str                              # VD: "µg/m³" hoặc "us_aqi_subindex"
    source: Literal["openaq", "waqi"]
    qa_flags: frozenset[QAFlag]            # frozenset() = sạch; VD: {"low_cost", "out_of_range"}


@dataclass(frozen=True)
class ExternalForecastPoint:
    station_id: str
    forecast_made_at_utc: datetime         # UTC lúc gọi API (hoặc mốc quy ước nếu backfill)
    target_at_utc: datetime                # UTC giờ mục tiêu
    is_backfill: bool                      # True = dữ liệu hồi tố; False = snapshot thu live
    pm2_5: float | None                    # µg/m³ (CAMS)
    temperature_2m: float | None           # °C
    relative_humidity_2m: float | None     # %
    wind_speed_10m: float | None           # m/s
    wind_direction_10m: float | None       # deg
    precipitation: float | None            # mm
    qa_flags: frozenset[QAFlag]


@dataclass(frozen=True)
class FeatureMatrix:
    station_id: str
    feature_schema_version: str
    as_of_utc: datetime                    # Thời điểm cắt chống leakage (UTC)
    horizon: int                           # 1..24
    rows: Sequence[dict[str, float | None]]


@dataclass(frozen=True)
class ModelMetadata:
    model_version_id: str
    station_id: str
    task_id: str                           # VD: "pm25_24h"
    model_family: Literal["ridge_cv_24", "lightgbm"]
    feature_schema_version: str
    status: Literal["candidate", "validated", "production", "archived", "rejected"]
    trained_at_utc: datetime
    data_window_start_utc: datetime
    data_window_end_utc: datetime
    validation_mae_mean: float | None = None  # µg/m³; None khi mới 'candidate', điền khi record_validation


@dataclass(frozen=True)
class ForecastPoint:
    horizon: int                           # 1..24
    target_at_utc: datetime                # UTC
    pm25_pred: float                       # µg/m³
    cams_raw: float | None                 # µg/m³ (lưu cố định lúc suy luận để hiển thị & đánh giá live)


@dataclass(frozen=True)
class ForecastBundle:
    station_id: str
    task_id: str
    issued_at_utc: datetime                # UTC
    model_version_id: str                  # Hoặc định danh fallback theo Câu hỏi mở #4
    data_quality_status: Literal["healthy", "degraded", "stale"]
    points: Sequence[ForecastPoint]        # Tối đa 24 điểm (h=1..24)


@dataclass(frozen=True)
class SystemHealthReport:
    overall_status: Literal["healthy", "degraded", "unhealthy"]
    checked_at_utc: datetime
    station_freshness_hours: dict[str, float | None]
    last_successful_forecast_utc: datetime | None
    recent_violation_count_24h: int
```

### 1.2. Chữ ký 7 Interface chính (Python `Protocol`)

```python
# 1. ObservationRepository — Module: observation | Caller: feature, training, evaluation
class ObservationRepository(Protocol):
    def get_observations(
        self,
        station_id: str,
        variable: str,
        start_utc: datetime,
        end_utc: datetime,
        sources: Sequence[Literal["openaq", "waqi"]] = ("openaq",),
        exclude_flags: frozenset[QAFlag] = frozenset({"out_of_range"}),
    ) -> Sequence[ObservationPoint]:
        """Trả chuỗi số đo theo ts_utc tăng dần.
        Lưu ý anti-leakage cho evaluation: truyền end_utc = bundle.issued_at_utc khi tính baseline live.
        Lỗi: StationNotFoundError, ValueError (không phải UTC), StorageUnavailableError."""
        ...


# 2. ExternalForecastRepository — Module: observation | Caller: feature, forecast
class ExternalForecastRepository(Protocol):
    def get_latest_snapshot(
        self,
        station_id: str,
        as_of_utc: datetime,
        target_start_utc: datetime,
        target_end_utc: datetime,
        allow_backfill: bool = False,
    ) -> Sequence[ExternalForecastPoint]:
        """Lấy bản dự báo CAMS + thời tiết mới nhất thỏa forecast_made_at_utc <= as_of_utc.
        Inference mặc định allow_backfill=False; training trên lịch sử có thể bật allow_backfill=True.
        Lỗi: StationNotFoundError, InsufficientDataError, ValueError, StorageUnavailableError."""
        ...


# 3. FeatureProvider — Module: feature | Caller: training, forecast
class FeatureProvider(Protocol):
    def build_inference_features(
        self,
        station_id: str,
        as_of_utc: datetime,
        horizons: Sequence[int] = tuple(range(1, 25)),
    ) -> dict[int, FeatureMatrix]:
        """Chỉ dùng dữ liệu có ts_utc <= as_of_utc và forecast_made_at_utc <= as_of_utc.
        Lỗi: StationNotFoundError, InsufficientDataError, StorageUnavailableError."""
        ...

    def build_training_dataset(
        self,
        station_id: str,
        start_utc: datetime,
        end_utc: datetime,
        horizons: Sequence[int] = tuple(range(1, 25)),
    ) -> dict[int, FeatureMatrix]:
        """Tạo tập feature lịch sử trên lưới giờ liên tục cho walk-forward CV.
        Lỗi: StationNotFoundError, InsufficientDataError, StorageUnavailableError."""
        ...


# 4. ModelRegistry — Module: model_registry | Caller: training, forecast, evaluation, serving
class ModelRegistry(Protocol):
    def register_candidate(
        self,
        metadata: ModelMetadata,
        artifact_bytes: bytes,
    ) -> str:
        """Đăng ký model trạng thái 'candidate' kèm artifact & checksum. Trả model_version_id.
        Caller: training (TrainingRunner).
        Lỗi: ValueError, StorageUnavailableError."""
        ...

    def record_validation(
        self,
        model_version_id: str,
        passed: bool,
        report: dict[str, float],
        reason: str,
    ) -> ModelMetadata:
        """Ghi kết quả Promotion Gate vào ml.model_validations và chuyển 'candidate' -> 'validated' hoặc 'rejected'
        trong 1 transaction. Cập nhật validation_mae_mean.
        Caller: training (TrainingRunner).
        Lỗi: KeyError, ValueError (không ở trạng thái candidate), StorageUnavailableError."""
        ...

    def promote_to_production(self, model_version_id: str, reason: str) -> ModelMetadata:
        """Chuyển 'validated' -> 'production' và 'archived' bản cũ trong 1 transaction.
        Caller: training (TrainingRunner) hoặc CLI vận hành.
        Lỗi: PromotionGateFailedError, KeyError, StorageUnavailableError."""
        ...

    def rollback_to_version(
        self,
        station_id: str,
        task_id: str,
        target_version_id: str,
        reason: str,
    ) -> ModelMetadata:
        """Khôi phục bản 'archived' về 'production' và chuyển bản hiện tại sang 'archived' trong 1 transaction.
        Lỗi: KeyError, ArtifactCorruptedError, StorageUnavailableError."""
        ...

    def get_production_model(self, station_id: str, task_id: str) -> ModelMetadata:
        """Lấy metadata model đang active cho trạm và task.
        Lỗi: NoProductionModelError, StorageUnavailableError."""
        ...

    def load_artifact(self, model_version_id: str) -> bytes:
        """Tải binary artifact đã kiểm tra checksum SHA-256.
        Lỗi: KeyError, ArtifactCorruptedError, StorageUnavailableError."""
        ...


# 5. ForecastService — Module: forecast | Caller: serving, evaluation
class ForecastService(Protocol):
    def get_latest_forecast(self, station_id: str, task_id: str) -> ForecastBundle:
        """Đọc dự báo mới nhất kèm trạng thái chất lượng dữ liệu đầu vào.
        Lỗi: StationNotFoundError, InsufficientDataError, StorageUnavailableError."""
        ...

    def get_forecasts_by_target_window(
        self,
        station_id: str,
        task_id: str,
        target_start_utc: datetime,
        target_end_utc: datetime,
    ) -> Sequence[ForecastBundle]:
        """Lấy dự báo quá khứ để Evaluation đối chiếu với ground truth.
        Lỗi: StationNotFoundError, StorageUnavailableError."""
        ...


# 6. DataQualityHealthService — Module: monitoring | Caller: forecast, serving
class DataQualityHealthService(Protocol):
    def get_system_health(self) -> SystemHealthReport:
        """Tổng hợp độ tươi dữ liệu (từ ops.station_health_state), lần forecast gần nhất
        (từ ops.pipeline_runs) và số lỗi 24h — hoàn toàn từ bảng của monitoring.
        Lỗi: StorageUnavailableError."""
        ...

    def get_station_quality_status(
        self,
        station_id: str,
        as_of_utc: datetime,
    ) -> Literal["healthy", "degraded", "stale"]:
        """Đánh giá độ tin cậy dữ liệu đầu vào của 1 trạm tại thời điểm suy luận dựa trên
        ops.station_health_state đã được observation đẩy sang.
        Lỗi: StationNotFoundError, StorageUnavailableError."""
        ...


# 7. MonitoringRecorder — Module: monitoring | Caller: 6 module còn lại (trừ monitoring & model_registry)
class MonitoringRecorder(Protocol):
    def record_pipeline_run(
        self,
        module: str,
        status: Literal["success", "partial", "failed"],
        started_at_utc: datetime,
        finished_at_utc: datetime,
        detail: dict[str, object] | None = None,
    ) -> None: ...

    def record_quality_event(
        self,
        source: str,
        station_id: str | None,
        severity: Literal["info", "warning", "critical"],
        code: str,
        message: str,
        occurred_at_utc: datetime,
    ) -> None: ...

    def record_station_freshness(
        self,
        station_id: str,
        source: Literal["openaq", "waqi", "openmeteo"],
        last_data_ts_utc: datetime,
        recorded_at_utc: datetime,
    ) -> None:
        """observation gọi sau mỗi lượt ingest thành công để cập nhật ops.station_health_state,
        giúp monitoring tính độ tươi mà không cần đọc bảng của observation."""
        ...
```

*Vì sao dùng `Protocol` + `dataclass(frozen=True)` thay vì dict thô hay ORM model:* `Protocol` cho phép mock dễ dàng khi viết unit test mà không cần DB thật, còn `frozen=True` (và `frozenset`) đảm bảo dữ liệu đọc ra không bị module gọi vô tình sửa đổi.

---

## 2. Data Contract cho từng Nguồn Dữ liệu

> **Nguyên tắc chung:** Mọi JSON nguyên bản đều được lưu vào `raw.raw_payloads` **trước khi** kiểm tra contract.  
> *Vì sao:* Nếu sau này phát hiện luật lọc sai hoặc cần thêm biến mới, luôn có dữ liệu gốc để tái xử lý mà không mất lịch sử.

### 2.1. OpenAQ v3 (Ground truth theo giờ — Nguồn chính)

| Hạng mục | Quy định Contract |
|---|---|
| **Trường bắt buộc** | `location_id` (`int`), `sensor_id` (`int`), `parameter.name` (`str`), `parameter.units` (`str`), `value` (`float`), `period.datetimeFrom.utc` & `period.datetimeTo.utc` (ISO-8601 UTC) |
| **Đơn vị** | Theo từng sensor; với `pm25` bắt buộc `µg/m³`. Các chất phụ (`pm10`, `no2`, `o3`, `co`, `so2`) lưu đúng đơn vị gốc đã đăng ký trong bảng `sensors` |
| **Khoảng giá trị hợp lệ & Cờ QA** | PM2.5: `[0.0, 1000.0] µg/m³`. Riêng trạm cảm biến rẻ Dragon (`6123215`) luôn thêm cờ `low_cost` vào `qa_flags`; giá trị `> 500 µg/m³` ghi cảnh báo mềm để đối chiếu. Các cờ được phép tổ hợp (VD: `{"low_cost", "out_of_range"}`) |
| **Độ trễ tối đa chấp nhận** | Live: `≤ 3 giờ` (`healthy`); `> 3 giờ` → `degraded`; `> 12 giờ` → `stale` / `critical`. Chấp nhận dữ liệu về muộn trong cửa sổ kéo lại 48h (upsert idempotent) |
| **Hành động khi vi phạm** | • Thiếu trường / sai kiểu / sai múi giờ: loại bản ghi + ghi `data_quality_events`<br>• Ngoài `[0, 1000] µg/m³`: vẫn lưu kèm thêm cờ `out_of_range` trong `qa_flags` (mặc định bị loại khi đọc cho feature/train/eval)<br>• Đơn vị lạ chưa có quy tắc đổi: loại bản ghi + cảnh báo dev (không dừng các sensor khác) |

*Vì sao kiểm tra đơn vị theo từng `sensor_id`:* Một location OpenAQ có nhiều cảm biến đo các chất khác nhau với đơn vị riêng; gộp mù theo location sẽ làm sai lệch hoàn toàn ground truth.

### 2.2. Open-Meteo (CAMS + Thời tiết dự báo — Chỉ dùng làm Feature)

| Hạng mục | Quy định Contract |
|---|---|
| **Tham số API bắt buộc** | Bắt buộc truyền tường minh **`timezone=UTC`** (cho cả Air Quality API và Weather Forecast API) và **`wind_speed_unit=ms`** (vì mặc định Weather API trả `km/h`). Với backfill thời tiết, ưu tiên endpoint `previous-runs-api.open-meteo.com/v1/forecast` |
| **Trường bắt buộc & Múi giờ** | `latitude` (`float`), `longitude` (`float`), `utc_offset_seconds == 0`, `hourly_units` (`dict`), `hourly.time` (`list[str]`), `hourly.pm2_5` (`list[float \| null]`), các mảng thời tiết (`temperature_2m`, `relative_humidity_2m`, `wind_speed_10m`, `wind_direction_10m`, `precipitation`; tùy chọn `boundary_layer_height`). Mọi mảng trong `hourly` phải cùng độ dài. Vì `hourly.time` là chuỗi ISO-8601 **không kèm hậu tố `Z`** (VD: `"2026-12-10T00:00"`), validator bắt buộc kiểm tra `utc_offset_seconds == 0` rồi gắn tường minh `tzinfo=timezone.utc`. Hệ thống tự đóng dấu `forecast_made_at_utc` ngay lúc gọi API và gắn `is_backfill` (`False` khi live, `True` khi hồi tố) |
| **Đơn vị** | Kiểm tra `hourly_units` khớp chính xác: `pm2_5` (`µg/m³` — chuẩn hóa ký tự Greek mu `μg/m³` `U+03BC` về `µg/m³` `U+00B5`), `temperature_2m` (`°C`), `relative_humidity_2m` (`%`), `wind_speed_10m` (`m/s`), `wind_direction_10m` (`°`), `precipitation` (`mm`) |
| **Khoảng giá trị hợp lệ** | `pm2_5 ∈ [0, 1500]`, `temperature_2m ∈ [-10, 55]`, `relative_humidity_2m ∈ [0, 100]`, `wind_speed_10m ∈ [0, 60]`, `wind_direction_10m ∈ [0, 360]`, `precipitation ∈ [0, 500]`. Snapshot live phải phủ đủ `≥ 24` giờ tương lai liên tiếp (`h = 1..24`) |
| **Độ trễ tối đa chấp nhận** | Snapshot live dùng cho inference phải có `forecast_made_at_utc` mới trong `≤ 2 giờ` (`healthy`); `2–6 giờ` → `degraded`; `> 6 giờ` → `stale` |
| **Hành động khi vi phạm** | • `utc_offset_seconds != 0` / mảng lệch độ dài / sai `hourly_units` / thiếu `hourly.time`: loại toàn bộ payload + dừng ghi batch (giữ snapshot hợp lệ trước đó) + cảnh báo<br>• Thiếu `pm2_5` (CAMS) ở horizon `h`: gắn trạng thái `degraded`, không nội suy bừa cho feature chính<br>• Biến thời tiết phụ ngoài khoảng/null: thêm cờ `out_of_range`, xử lý theo luật impute của `feature` |

*Lưu ý giới hạn Backfill:* JSON Open-Meteo không có mốc phát hành dự báo và Air Quality API không lưu lịch sử previous runs cho CAMS `pm2_5`. Do đó tự gắn `forecast_made_at_utc` khi thu live và tách biệt cờ `is_backfill` là bắt buộc để `live_metrics` phản ánh đúng độ chính xác thực tế (chi tiết tại `00_overview.md`, mục 3.5).

### 2.3. WAQI (Real-time — Nguồn phụ)

| Hạng mục | Quy định Contract |
|---|---|
| **Trường bắt buộc** | `status == "ok"`, `data.idx` (`int`), `data.time.iso` (ISO-8601 có offset → đổi sang UTC; không dùng `data.time.v` vì là epoch giả theo giờ địa phương), `data.iaqi.pm25.v` (`int \| float`) |
| **Đơn vị** | `us_aqi_subindex` (chỉ số con US EPA, không có đơn vị). Không bao giờ ghi đè thành `µg/m³`; nếu quy đổi ngược theo bảng breakpoint EPA bắt buộc thêm cờ `converted_from_aqi` vào `qa_flags` |
| **Khoảng giá trị hợp lệ** | `iaqi.pm25.v ∈ [0, 500]` (nếu `(500, 999]` vẫn lưu kèm thêm cờ `extreme_aqi`; `< 0` hoặc `> 999` loại bỏ) |
| **Độ trễ tối đa chấp nhận** | `≤ 3 giờ` so với thời điểm kéo (`now_utc - data.time.utc <= 3h`). Vì chỉ là nguồn phụ real-time, trễ quá 3h thêm cờ `stale` vào `qa_flags` |
| **Hành động khi vi phạm** | • `status != "ok"` hoặc thiếu `iaqi.pm25`: bỏ qua lượt ghi + ghi monitoring, không dừng pipeline chính<br>• Ngoài `[0, 999]` hoặc sai định dạng thời gian: loại bản ghi + ghi `data_quality_events` |

*Vì sao tách rạch ròi đơn vị WAQI khỏi OpenAQ:* Sub-AQI bị làm tròn theo bậc thang EPA nên có sai số lượng tử hóa; trộn thẳng với `µg/m³` của OpenAQ sẽ làm nhiễu ground truth và sai lệch đánh giá model.

---

## 3. Bảng Xử lý Lỗi (Error Handling Matrix)

> **Nguyên tắc xử lý lỗi & Vì sao:** Cô lập lỗi theo nguồn/trạm, retry có giới hạn với lỗi tạm thời, và ưu tiên giữ dự báo cũ kèm cảnh báo thay vì phát số sai — vì hệ thống chạy trên hạ tầng miễn phí nên lỗi mạng/rate limit là bình thường, không thể để 1 sự cố nhỏ làm sập toàn bộ pipeline.

| Loại lỗi | Phát hiện ở đâu | Xử lý thế nào | Ghi Monitoring? |
|---|---|---|---|
| **HTTP 401 (Unauthorized)** | `observation` (connectors) | Không retry (key sai/hết hạn). Dừng nhánh của nguồn đó, tiếp tục các nguồn khác; bắn cảnh báo khẩn cho dev kiểm tra secret. | Có (`critical` + alert) |
| **HTTP 403 (Forbidden)** | `observation` (connectors) | Không retry. Dừng nhánh nguồn/endpoint bị chặn, giữ pipeline các nguồn khác; cảnh báo dev kiểm tra quyền API. | Có (`critical` + alert) |
| **HTTP 429 (Rate Limit)** | `observation` (connectors) | Đọc header `Retry-After` / `x-ratelimit-reset` hoặc exponential backoff + jitter (tối đa 3 lần). Nếu vẫn 429: bỏ qua lượt này, chờ lần chạy sau (đã có cửa sổ bù 48h). | Có (`warning`; `critical` nếu lặp ≥ 3 lượt) |
| **HTTP 5xx (Server Error)** | `observation` (connectors) | Retry tối đa 3 lần có backoff (`2s → 6s → 18s`). Nếu vẫn lỗi: kết thúc nhánh trạng thái `partial`/`failed`, chờ lượt sau kéo bù. | Có (`warning`; alert nếu `> 3h`) |
| **Timeout / lỗi mạng** | `observation`, `serving` (Telegram API) | Đặt timeout tường minh (connect/read). Retry tối đa 3 lần có backoff. Webhook Telegram luôn trả `200` sớm + xử lý nền để tránh retry trùng. | Có (`warning`) |
| **JSON sai cấu trúc / sai timezone** | `observation` (validator) | Lưu nguyên bản vào `raw_payloads` để debug; loại bản ghi/payload hỏng, không ghi đè dữ liệu sạch cũ; cảnh báo dev (API nguồn có thể đã đổi schema). | Có (`critical` + alert) |
| **Đơn vị lạ (unexpected unit)** | `observation` (validator) | Không tự đoán phép đổi. Loại bản ghi của sensor vi phạm, tiếp tục các sensor khác; cảnh báo dev cập nhật bảng ánh xạ đơn vị. | Có (`critical` + alert) |
| **Dữ liệu trễ (stale data)** | `observation` (đẩy freshness), `monitoring` | Vẫn lưu nếu hợp lệ; `observation` đẩy `last_data_ts_utc` qua `record_station_freshness`; `monitoring` chuyển trạng thái trạm sang `degraded` (`> 3h`) hoặc `stale` (`> 12h`); `forecast` gắn cờ độ tin cậy lên `ForecastBundle` để Bot báo rõ người dùng. | Có (`warning` / `critical` + alert khi `> 12h`) |
| **Thiếu giờ (missing hours)** | `feature` (lưới giờ liên tục) | Dựng lưới giờ liên tục trước khi tính `LAG` để gap hiện rõ là `NULL`. Gap `1–2h`: điền theo luật có gắn cờ; gap dài (`> 3h`): đánh dấu thiếu feature và áp dụng chính sách theo **Câu hỏi mở #4**. | Có (`info` 1–2h; `warning` ≥ 3h) |
| **Chưa có model `production` (`NoProductionModelError`)** | `forecast` (`InferenceRunner`) | Bắt tường minh `NoProductionModelError` (xảy ra lúc cold-start hoặc lần train đầu trượt Promotion Gate) — không để cron crash lặp mỗi giờ. Xử lý theo chính sách đã chốt ở **Câu hỏi mở #4** (`00_overview.md`) và tách khỏi `live_metrics` của model ML. | Có (`warning` cho tới khi có bản `production` đầu tiên) |
| **Train lỗi (crash / NaN / reject)** | `training` | Dừng job train, lưu log lỗi vào `training_runs` (và `rejected` nếu fail gate), giữ nguyên 100% model `production` hiện tại để inference không gián đoạn; gửi cảnh báo dev. | Có (`critical` nếu crash; `warning` nếu reject) |
| **DB không kết nối được (Neon down / sleep)** | Mọi Repository | Retry kết nối 3 lần (phòng Neon cold-start). Nếu vẫn lỗi: job batch thoát lỗi (CI báo đỏ); FastAPI trả HTTP `503`; Bot báo tạm gián đoạn. Ghi stderr/CI logs + bắn Telegram trực tiếp. | Không thể ghi DB → fallback log CI + cảnh báo Telegram trực tiếp |
