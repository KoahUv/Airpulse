# AirPulse — Ngữ cảnh dự án cho Claude Code

> File này tóm tắt toàn bộ quá trình thiết kế (đã qua 2 vòng phản biện AI + góp ý của thầy hướng dẫn).
> Đọc kỹ trước khi làm bất cứ việc gì trong repo.

## 1. Dự án là gì

Hệ thống **thu thập, lưu trữ và khai thác dữ liệu ô nhiễm không khí Hà Nội theo giờ**.
Ứng dụng đầu tiên: **dự báo PM2.5 (µg/m³) cho 24 giờ tới** tại **1 trạm chính + 1 trạm phụ** (chốt sau probe 3/12/2026, xem mục 2), gửi khuyến nghị qua Telegram bot
(khung giờ sạch nhất trong ngày), và **tự đo sai số của chính nó trên dữ liệu live**.

- Người làm: sinh viên năm 2, làm solo, mục tiêu học + nộp Lab + portfolio phỏng vấn intern (MLE).
- Thời gian: 3/12/2026 → 31/1/2027 (8 tuần, ~15–20 giờ/tuần). Chi phí vận hành: 0 đồng.
- Bản chất bài toán ML: **hiệu chỉnh dự báo CAMS theo trạm đo thật** (post-processing / bias correction).
- Tiêu chí thành công: model thắng **cả 3 baseline** (naive, seasonal naive, CAMS gốc) trên **dữ liệu live**.

## 2. Các quyết định đã chốt (và lý do — đừng đảo ngược nếu không được hỏi)

| Quyết định | Lý do |
| --- | --- |
| Ground truth = trạm đo thật (WAQI và/hoặc OpenAQ v3), KHÔNG dùng Open-Meteo làm ground truth | Open-Meteo AQ là output mô hình CAMS global 0.4° (~45 km), các quận Hà Nội gần như cùng 1 ô lưới |
| **Trạm chính = Nhân Chính** (OpenAQ location `4946812`, PM2.5 sensor `13502151`); **trạm phụ = Dragon** (`6123215`, sensor `14581375`, cảm biến rẻ AirGradient, cờ `low_cost`). Nguồn lịch sử = **OpenAQ v3**; WAQI chỉ thu real-time đi tới | Probe 540 ngày (3/12/2026): Nhân Chính ~96% giờ có dữ liệu từ 3/7/2025, còn sống; Dragon ~97% từ 8/11/2025, còn sống. Các trạm mạng Hà Nội còn lại đã ngừng hoặc độ phủ < 55% |
| Watchlist (thu nếu có, không đưa vào training chính): Giải Phóng `4946813` (ngừng 19/11/2026, ~92,5% khi còn chạy), Lưu Quang Vũ `2161292` (53%, gap tới 36 ngày), WAQI `1583` (cùng tọa độ 556 Nguyễn Văn Cừ, OpenAQ ngừng 15/7 nhưng WAQI còn cập nhật) | Trạm có thể sống lại hoặc cho thí nghiệm offline. Thiết kế phải **không gắn chặt một trạm**: `station_id` ở mọi bảng, danh sách trạm trong `configs/config.yaml` |
| Dữ liệu Dragon là cảm biến rẻ: ghi rõ trong README/Limitations, cân nhắc hiệu chỉnh độ ẩm; không coi là chuẩn | PM2.5 loại này thường đọc cao khi ẩm |
| Open-Meteo chỉ dùng làm **feature**: dự báo CAMS + dự báo thời tiết, lưu kèm `forecast_made_at` | Chống leakage: lúc dự báo thật chỉ có *dự báo* thời tiết, không có thời tiết thực tại t+h |
| Target = **PM2.5 theo giờ**, không phải `us_aqi` | US AQI dùng trung bình trượt 24h cho PM → quá mượt. AQI chỉ quy đổi ở bước hiển thị |
| Horizon h = 1…24, **24 model RidgeCV riêng, train bằng vòng lặp** (không `MultiOutputRegressor`, không đưa `h` làm feature trong Ridge) | Mỗi h có X riêng (exog tại t+h); `h` làm feature chỉ dịch intercept, không đổi được trọng số lag theo h |
| Chia dữ liệu theo thời gian, **walk-forward CV**, scaler fit trong Pipeline | Chống leakage, có shift theo mùa |
| **Lưới giờ liên tục** (`generate_series` + LEFT JOIN) trước khi tính `LAG` | `LAG`/`ROWS BETWEEN` đếm theo dòng → sai khi thiếu giờ. `RANGE BETWEEN INTERVAL` chỉ sửa được rolling, không sửa được LAG |
| **Batch inference**: job mỗi giờ predict → ghi DB; API/bot chỉ đọc DB | Render free ngủ sau 15 phút, filesystem không bền |
| Ingest idempotent: mỗi lần kéo lại 48h + upsert; cron ở phút lẻ (`17 * * * *`) | GitHub cron có thể trễ/bị bỏ lượt |
| Bot Telegram: webhook trên FastAPI, trả 200 ngay + `BackgroundTasks`, chống trùng `update_id`, kiểm tra secret token. Tin 6:30 do GitHub Actions gọi thẳng Telegram API | Cold start Render, Telegram retry |
| DB = **PostgreSQL (Neon)**, không phải MySQL | |
| `observations` dạng **dọc (long format)**: `(station_id, variable_id, ts, value, unit, source)` | Thêm biến/nguồn mới không phải sửa schema |
| Thu dữ liệu **rộng hơn mức task đầu cần**: mọi chất ô nhiễm trạm có, thời tiết thực đo + dự báo, lịch sự kiện, giữ nguyên JSON gốc | Góp ý của thầy: chừa "khoảng trống" cho bài toán tương lai; dữ liệu không thu hôm nay thì không lấy lại được |

## 3. Kiến trúc (thiết kế top-down, triển khai bottom-up)

Dữ liệu chảy một chiều qua 4 hệ thống con; hệ thống con 5 quan sát cả bốn.
Mỗi vùng dữ liệu là **một schema riêng trong PostgreSQL**: `raw`, `clean`, `feature`, `serving`, `monitoring`.

| # | Hệ thống con | Thư mục | Đầu vào → Đầu ra | Chừa sẵn để mở rộng |
| --- | --- | --- | --- | --- |
| 1 | Thu thập & lưu trữ | `src/airpulse/ingestion` | API nguồn → `raw` (JSON gốc) + `clean` (đã QA, dạng dọc) | Nguồn mới = thêm 1 file trong `connectors/` (kế thừa `base.py`) |
| 2 | Xử lý & feature | `src/airpulse/processing` | `clean` → `feature` (lưới giờ + feature dùng chung) | Feature mới không ảnh hưởng feature cũ |
| 3 | Học máy | `src/airpulse/ml` | `feature` + config task → model đăng ký + `serving` | **Task registry**: task mới = thêm 1 file `configs/tasks/*.yaml` |
| 4 | Phục vụ | `src/airpulse/serving` | `serving` → API (`/health`, `/stations`, `/predict/{task}`, `/metrics/live`) + bot | Kênh mới (dashboard…) chỉ đọc API |
| 5 | Giám sát | `src/airpulse/monitoring` | log + đầu ra 4 HT kia → `monitoring` | Metric mới cho task mới |

Chu kỳ mỗi giờ (`hourly_pipeline.yml`): ingest → QA/chuẩn hóa → feature → predict (mọi task đang bật) → evaluate. Bước sau chỉ chạy khi bước trước thành công.
Chu kỳ khác: `weekly_train.yml` (retrain, chỉ thay model nếu MAE validation không tệ hơn), `daily_notify.yml` (6:30 VN = `30 23 * * *` UTC), `keepalive.yml` (GitHub tắt cron repo public sau 60 ngày không hoạt động).

**Hướng mở rộng tương lai (CHƯA làm trong MVP):** cảnh báo sớm đợt ô nhiễm 1–3 ngày; phân tích nguyên nhân đợt ô nhiễm; ước lượng cho quận không có trạm; dự báo khoảng (quantile/conformal); dashboard.

## 4. Quy tắc làm việc với agent — QUAN TRỌNG

Người dùng đang **học**. Thầy và interviewer sẽ hỏi vặn từng quyết định.

- **[Tự viết]** — người dùng tự viết code. Claude **chỉ giải thích, gợi ý khi bí, review**. **KHÔNG viết hộ, KHÔNG sửa thẳng file.**
  Áp dụng cho: schema SQL + QA từng field, `hourly_grid`, SQL feature, chia dữ liệu / walk-forward, `train.py`, `evaluate.py`, `messages.py`, EDA, phân tích lỗi, các tài liệu thiết kế trong `docs/`, danh sách test case.
- **[Agent]** — Claude được viết code. Giải thích ngắn gọn để người dùng đọc hiểu trước khi commit.
  Áp dụng cho: connectors gọi API, workflow YAML, Dockerfile/compose, FastAPI boilerplate, webhook bot, `registry.py`, `predict.py`, `data_quality.py`, `pipeline_health.py`, code test (sau khi người dùng đã nghĩ test case).
- **[Review chéo]** — tài liệu thiết kế và code [Tự viết] được review độc lập bởi một agent khác (Antigravity) trước khi gửi thầy.
- Khi review: chỉ ra lỗi, giải thích *vì sao*, đặt câu hỏi gợi mở — không đưa lời giải hoàn chỉnh trừ khi người dùng xin.
- Không thêm tính năng ngoài kế hoạch. Thầy đã góp ý thiết kế trước đây "ôm đồm".
- Không khẳng định điều chưa kiểm chứng về API bên ngoài (endpoint, độ phủ trạm…) — gọi thử hoặc nói rõ là chưa chắc.

## 5. Góp ý của thầy (đã tiếp thu)

1. Mục đích quá ngắn hạn → thiết kế "khoảng trống" cho mục đích xa hơn, thu thêm thông tin phụ. (Khởi điểm được đánh giá là rất tốt.)
2. Kiến trúc rời rạc → dựng theo top-down/bottom-up.
3. Dữ liệu: cần thiết kế rõ tổ chức trong Postgres, **ERD (thực thể – quan hệ), ràng buộc, bộ lọc, QA cho từng field**.
4. Hạ tầng, thư mục, lịch chạy: không cần đưa vào tài liệu thiết kế (để trong README).
5. Backend bot cần tài liệu riêng.
6. ML hơi đơn giản nhưng chấp nhận được do bản chất bài toán → làm dần, chừa chỗ cải thiện.
7. Tách tài liệu theo từng khâu: `docs/00_overview.md`, `01_data_design.md`, `02_ml_design.md`, `03_serving_design.md`, `04_monitoring_design.md`.

## 6. Kế hoạch 8 tuần

| Tuần | Ngày | Việc chính | Xong khi |
| --- | --- | --- | --- |
| 0 | 3–6/12 | ✅ Key OpenAQ + WAQI; ✅ probe 90 + 540 ngày, chốt trạm. Còn: tạo repo public; gửi thầy tài liệu tổng quan; sửa probe (coverage theo cửa sổ hiệu dụng + bảng theo tháng) | Biết dùng trạm nào, nguồn nào có lịch sử |
| 1 | 7–13/12 | `01_data_design.md` (ERD + QA từng field); `sql/*/schema.sql`; DB trên Neon; connectors; `qa.py`; workflow ingest | Cron chạy 24h liên tục không lỗi, `raw`/`clean` có dữ liệu mỗi giờ |
| 2 | 14–20/12 | Backfill; EDA; `hourly_grid`; SQL feature + test không leakage; 3 baseline | Có MAE 3 baseline theo từng horizon |
| 3 | 21–27/12 | `02_ml_design.md`; registry; 24 RidgeCV + walk-forward + MLflow | Model thắng naive ở phần lớn horizon (hoặc ghi rõ lý do) |
| 4 | 28/12–3/1 | `predict.py`, `evaluate.py`, monitoring; ghép đủ pipeline | **MVP**: chạy 3 ngày liền không can thiệp, có metric live |
| 5 | 4–10/1 | `03_serving_design.md`; FastAPI; bot webhook; tin 6:30 | `/forecast` trên Telegram trả đúng dữ liệu DB |
| 6 | 11–17/1 | Test, CI (pytest + ruff), Docker, deploy Render, ping keepalive; `04_monitoring_design.md` | Người khác `docker compose up` chạy được; CI xanh |
| 7 | 18–24/1 | LightGBM (`h` làm feature), phân tích lỗi, (tuỳ chọn) dự báo khoảng; 10–20 người dùng thật | Bảng so sánh Ridge/LightGBM/baseline trên test + live |
| 8 | 25–31/1 | README, DagsHub, báo cáo Lab, video demo, dự phòng | Gửi thầy đủ repo + báo cáo + link bot + video |

Nếu trễ, cắt theo thứ tự: dự báo khoảng → DagsHub → LightGBM → Docker → giảm còn 1 trạm. **Không bao giờ cắt pipeline thu dữ liệu và live monitoring.**

## 7. Rủi ro đã biết

- WAQI API free chỉ có real-time, trả **AQI con** (không phải µg/m³) → quy đổi ngược bằng breakpoint EPA, ghi sai số làm tròn vào mục Limitations. Lịch sử theo giờ phải xin qua form data-platform.
- **Điểm đơn lỗi (single point of failure):** chỉ 1 trạm chính phủ còn sống tốt. 556 Nguyễn Văn Cừ (ngừng 15/7/2026) và Giải Phóng (ngừng 19/11/2026) đã dừng trên OpenAQ. Giảm rủi ro: thu Dragon + watchlist, thiết kế không gắn một trạm.
- Lịch sử thực tế chỉ ~17 tháng (từ 3/7/2025), mới **một mùa đông** → ít đợt ô nhiễm nặng để học; không hứa kết quả cảnh báo sớm. Ước lượng cho quận không có trạm: **không khả thi**.
- Probe 540 ngày chưa cho biết **khoảng thủng nằm ở tháng nào** của Nhân Chính (~430h thiếu). Cần bảng theo tháng trước khi chia train/test.
- Script probe tính coverage trên cả cửa sổ nên trạm bắt đầu muộn bị trừ điểm oan (leading gap 532h của Nhân Chính, 3594h của Dragon). Đã nhờ sửa.
- Trạm Đại sứ quán Mỹ đã chết (OpenAQ dừng 2016/2025; WAQI 8641 không có PM2.5).
- Dữ liệu train ban đầu rơi vào mùa chuyển sang ô nhiễm → distribution shift; retrain hàng tuần.
- Render free: 750 giờ/tháng tính chung cả workspace; ping bằng cron-job.org mỗi 10–14 phút.

## 8. Trạng thái hiện tại (3/12/2026)

- [x] Thiết kế tổng quan v3 đã xong (Claude Docs, chưa gửi thầy).
- [x] Đã có cấu trúc thư mục; `scripts/probe_sources.py` đã viết lại (httpx + `.env`) và chạy thật.
- [x] Có key OpenAQ + WAQI (trong `.env`).
- [x] Probe 90 ngày + 540 ngày xong (`data/probe/*.json`). **Đã chốt trạm:** chính Nhân Chính, phụ Dragon.
- [ ] Sửa probe: coverage theo cửa sổ hiệu dụng, bảng theo tháng, top 5 gap nội bộ (cho Nhân Chính, Dragon, Giải Phóng, Lưu Quang Vũ).
- [ ] Kiểm tra `data/probe/*.json` không chứa token trước khi commit.
- [ ] Tạo repo GitHub public.
- [ ] Gửi thầy tài liệu tổng quan v3.

**Việc tiếp theo:** hoàn tất các ô trên (tuần 0). Sau đó người dùng tự vẽ ERD cho `01_data_design.md` ([Tự viết]) — Claude chỉ review.

Phác thảo ERD mức khái niệm (để review, không phải đáp án cuối):
```text
Source 1──<N Station
Station 1──<N Observation >──N 1 Variable     (PK ghép: station_id, variable_id, ts)
Station 1──<N ExogForecast                     (station_id, forecast_made_at, target_ts)
Task 1──<N ModelVersion 1──<N Prediction >──N 1 Station
Station 1──<N Subscriber
Event — độc lập, nối với số đo theo thời gian
```

## 9. Học song song

- DE: DeepLearning.AI Data Engineering Professional Certificate — **Course 1 trước** (yêu cầu → kiến trúc, vòng đời DE). Lab trên AWS: lấy khái niệm, không sa đà công cụ.
- ML: Andrew Ng (regularization, error analysis, boosting) + sách *Forecasting: Principles and Practice* (Hyndman, miễn phí) cho phần chuỗi thời gian.
- Thiết kế hệ thống: *Designing Machine Learning Systems* (Chip Huyen) — ch.1–3, 5 (feature/leakage), 7 (batch vs online), 8 (shift, monitoring).
- Postgres: chương Constraints trong tài liệu chính thức. Docker/Postgres: Data Engineering Zoomcamp (DataTalksClub).
- Nguyên tắc: không học trước quá 1–2 tuần; học xong áp ngay vào dự án.

## 10. Quy ước kỹ thuật

- Python package `src/airpulse`, chạy bằng `python -m airpulse.<module>`. Notebook chỉ để phân tích.
- Mọi timestamp lưu **UTC**, làm tròn giờ. Hiển thị cho người dùng theo giờ Việt Nam (UTC+7).
- Không hardcode: trạm, ngưỡng QA, feature, horizon, alpha để trong `configs/`.
- Secrets chỉ ở `.env` (đã gitignore) và GitHub Secrets. `.env.example` chỉ ghi tên biến:
  `OPENAQ_API_KEY`, `WAQI_TOKEN`, `DATABASE_URL`, `TELEGRAM_BOT_TOKEN`, `TELEGRAM_WEBHOOK_SECRET`.
- Bot luôn kèm dòng: thông tin tham khảo, không phải tư vấn y tế.
- Người dùng giao tiếp bằng tiếng Việt, xưng "t"/"bro" — trả lời tiếng Việt, thân thiện, thẳng thắn.
