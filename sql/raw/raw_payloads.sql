-- Bảng tạm giữ nguyên JSON gốc từ API nguồn (hiện dùng cho snapshot Open-Meteo).
-- Mục đích: không mất dự báo CAMS/thời tiết "as-issued" trong lúc thiết kế dữ liệu chưa xong.
-- Chạy 1 lần (idempotent):  psql "$DATABASE_URL" -f sql/raw/raw_payloads.sql

CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.raw_payloads (
    id              bigserial   PRIMARY KEY,
    source          text        NOT NULL,          -- vd 'openmeteo_aq', 'openmeteo_weather'
    station_id      text,                          -- id trạm mà toạ độ request lấy từ đó
    endpoint        text        NOT NULL,          -- URL gốc, KHÔNG kèm query string
    request_params  jsonb,                         -- tham số query (không chứa secret)
    fetched_at_utc  timestamptz NOT NULL,          -- thời điểm gọi API = mốc "dự báo đã biết lúc nào"
    http_status     int,                           -- NULL nếu lỗi mạng / timeout (không có response)
    payload         jsonb                          -- body nguyên văn; nếu lỗi thì {"_error": ...}
);

CREATE INDEX IF NOT EXISTS raw_payloads_source_station_fetched_idx
    ON raw.raw_payloads (source, station_id, fetched_at_utc);
