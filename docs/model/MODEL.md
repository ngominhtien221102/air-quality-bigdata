# Mô hình dự báo PM2.5 (vai trò E)

Code và cách chạy: [spark/jobs/ml/](../../spark/jobs/ml/README.md) · Test: [tests/ml/](../../tests/ml/) · Hợp đồng: [SCHEMA_CONTRACT.md](../SCHEMA_CONTRACT.md)

Model đang dự báo mỗi giờ là bản cuối ngày 25/12/2026: cách đoán và điểm ở [mục 14](#14-bản-cuối-ngày-25122026-lightgbm-và-hồi-quy-tuyến-tính), cách nối vào hệ thống ở [mục 15](#15-chạy-mỗi-giờ-forecast_livepy), so với CAMS và trạm đo thật ở [mục 16](#16-cams-đã-có-dự-báo-sẵn-model-thêm-được-gì). Mục 1–13 nói về model Spark (`train_pm25.py`, `score_pm25.py`) làm trước đó, giữ lại để so sánh và chạy trên cụm Spark.

## 1. Bài toán

**Hồi quy:** dự báo nồng độ PM2.5 (µg/m³) tại từng trạm sau `h` giờ, `h ∈ {1, 3, 6, 12, 24}`.
Từ dự báo hồi quy suy ra, không train thêm mô hình phân loại:

| Đầu ra | Ý nghĩa |
|---|---|
| `pm25_pred` | Dự báo điểm |
| `pm25_lo80`–`pm25_hi80`, `pm25_lo90`–`pm25_hi90` | Khoảng dự báo 80 % / 90 % (split-conformal) |
| `p_usg` | P(PM2.5 ≥ 35,5), tức AQI ≥ 101 (kém cho nhóm nhạy cảm) |
| `p_unhealthy` | P(PM2.5 ≥ 55,5), tức AQI ≥ 151, ngưỡng phát cảnh báo của hợp đồng §2 |
| `alert_unhealthy` | `p_unhealthy` ≥ ngưỡng quyết định chọn trên kỳ hiệu chỉnh |
| `aqi_pred`, `aqi_level_pred` | AQI US EPA và mức (GOOD … HAZARDOUS) của dự báo điểm, cùng bảng với `ingestion/normalizer.py` |

## 2. Vị trí trong kiến trúc Lambda

```
dataset/ + HDFS parquet/aq, wx (B) + Open-Meteo ──► forecast_live.py (mỗi giờ, mục 15) ──► ES aqi_forecast ──► Kibana (D)

HDFS parquet/aq + parquet/wx (B) ──► train_pm25.py ──► models/pm25_forecast/{version} ──► score_pm25.py ──► ES aqi_forecast_spark
```

Mô hình chạy ở **Batch Layer**, không chạy trong Speed Layer: `iot_simulator.py` phát lại bản ghi với
`event_time = now`, nên chuỗi giờ của từng trạm không còn liên tục và các đặc trưng trễ (lag) mất ý nghĩa.

## 3. Dữ liệu và nhãn

* `parquet/aq` có hai loại "trạm" với ý nghĩa khác nhau:
  * `source = open_meteo` (`VN-HN-001`, `TH-BKK-001`, …): **điểm lưới của mô hình CAMS** (Open-Meteo Air Quality API), không phải thiết bị đo.
  * `source = openaq` (`OAQ-7441`, …): **trạm đo thật**.
* Sai số trên `open_meteo` đo khả năng "dự báo lại" mô hình CAMS; chỉ sai số trên `openaq` mới là sai số so với không khí thật. Mặc định train trên cả hai (`--label-source all`); `meta.json` luôn tách chỉ số theo nguồn (`metrics_by_source`).
* **Ánh xạ trạm → điểm thời tiết** (trả lời mục "Cần thống nhất với ML" của [weather.md](../batch/weather.md)): mỗi trạm được gán điểm Open-Meteo gần nhất (haversine) trong bán kính `--map-max-km` (mặc định 30 km); điểm Open-Meteo gán cho chính nó. Bảng ánh xạ lưu cùng model trong `meta.json → station_map`. Trạm không có điểm trong bán kính thì không có thời tiết (`has_weather = 0`).
* Lọc lỗi cảm biến theo §7.3: chỉ dùng `0 ≤ pm25 ≤ 1000`.
* **Điểm trùng chuỗi.** CAMS có ô lưới khoảng 45 km, nên các điểm Open-Meteo trong cùng một ô có PM2.5 giống hệt nhau từng giờ. Năm 2024: `VN-HCM-001/002/003`, `VN-BD-001`, `VN-DNA-001` chung một chuỗi, `VN-HN-001` trùng `VN-BN-001`, nên 20 điểm chỉ có 15 chuỗi khác nhau. `features.duplicate_series` tìm các nhóm này (so dấu vân tay của các cặp giờ–giá trị); từ vòng 4 mỗi chuỗi chỉ được tính **một lần** cả khi train, hiệu chỉnh và chấm điểm, nếu không chuỗi TP.HCM bị đếm 5 lần. Các điểm trùng mang tên chung `series_id`, nên khi score vẫn có dự báo; hai điểm cùng ô nhận dự báo gần bằng nhau, chỉ khác theo thời tiết tại từng điểm. `meta.json → data.duplicate_series` ghi các nhóm; `--keep-duplicate-series` tắt việc này.
* **PM2.5 của CAMS là dữ liệu theo giờ thật, không phải nội suy.** Trang tài liệu Open-Meteo ghi CAMS toàn cầu có bước 3 giờ; nếu các giờ ở giữa là nội suy thì `pm25_d1` tại t sẽ chứa giá trị của giờ t+1, t+2 (rò rỉ tương lai). Đã kiểm tra trên cả năm 2024: từ các mốc 3 giờ trước và sau chỉ dựng lại được 30–80 % biến động của giờ ở giữa (nội suy thì phải gần 100 %), nên không có rò rỉ này. Chuỗi có bước nhảy lớn hơn bình thường lúc 00 và 12 giờ UTC (7 và 19 giờ Việt Nam), khi lần chạy CAMS mới được ghép vào.
* **Dự báo thời tiết `parquet/wxf`** (tuỳ chọn, `--wxf`): thời tiết **đã được dự báo từ trước** cho từng giờ, không phải thời tiết đã xảy ra. `spark/jobs/ml/fetch_history.py` tải từ Previous Runs API của Open-Meteo (có từ 19/1/2024), mỗi giờ hai bản: `*_day1` (dự báo trước ít nhất 24 giờ) và `*_day2` (trước ít nhất 48 giờ). Lớp batch của nhóm chưa ghi bảng này.

## 4. Đặc trưng (mọi giá trị đều tại giờ phát hành t hoặc trước đó)

| Nhóm | Cột | Cách tính |
|---|---|---|
| PM2.5 hiện tại và trễ | `pm25`, `pm25_lag{1,2,3,6,12,24,48,168}`, `n_lag_missing` | Đúng giờ `t−k`: window `rangeBetween(-k, -k)`, không phải "dòng trước"; thiếu thì lấy `pm25` hiện tại như notebook 02 và đếm số lag thiếu |
| Cửa sổ trượt | `pm25_mean6`, `pm25_mean24`, `pm25_max24`, `pm25_std24`, `pm25_d1`, `pm25_d3` | `rangeBetween` trên chỉ số giờ, chỉ gồm `[t−n+1, t]` |
| Mức thường gặp cùng giờ | `pm25_samehour`, `samehour_lgap`, `now_anomaly` | `pm25_samehour`: trung bình PM2.5 tại **giờ trong ngày của giờ đích** qua 7 ngày gần nhất, chỉ các giờ ≤ t (thiếu thì lấy `pm25_mean24`); `samehour_lgap = log(1 + pm25_samehour) − log(1 + pm25)`; `now_anomaly` = log của PM2.5 hiện tại so với trung bình cùng giờ 7 ngày trước |
| Chất khác | `pm10`, `no2`, `o3`, `so2`, `co`, `pm_ratio` | Tại t; `pm_ratio = pm25 / (pm10 + 1)` |
| Thời tiết (điểm ánh xạ) | `temp_c`, `humidity_pct`, `wind_speed_ms`, `wind_u`, `wind_v`, `precip_mm`, `precip_6h`, `wind_mean6`, `rh_growth`, `has_weather` | Tại t; gió tách thành U/V; `rh_growth = (1 − RH/100)^−0,5` với RH ≤ 95 % (hạt bụi hút ẩm) |
| CAMS | `cams_pm25`, `cams_d3`, `cams_minus_obs`, `map_dist_km`, `is_model_point` | PM2.5 Open-Meteo tại điểm ánh xạ, cùng giờ t, và mức đổi của nó trong 3 giờ |
| Mức nền và bất thường | `anomaly6`, `anomaly24`, `level_24_168`, `trend24`, `lgap_24h`, `lgap_last_sameh`, `lgap_min24` | Trên thang log: PM2.5 đang cao hay thấp hơn mức cùng giờ 7 ngày, trung bình 6 và 24 giờ qua; 24 giờ qua so với tuần qua và so với hôm trước; so với cùng giờ hôm qua, với giờ đích của ngày gần nhất, với đáy 24 giờ |
| Ô lân cận | `nb_near_lgap`, `nb_near_d3`, `nb_near_d24`, `nb_region_lgap`, `nb_region_d24`, `nb_up_lgap`, `nb_up_d6` | PM2.5 tại t ở các ô CAMS khác (cách trên 30 km), trung bình có trọng số giảm theo khoảng cách (150 km, 500 km); `nb_up_*` chỉ lấy hướng gió đang thổi tới, trọng số cos² của góc với gió trung bình 3 giờ. Vị trí các ô lưu trong `meta.json → neighbours` |
| Dự báo thời tiết cho giờ đích (khi có `--wxf`) | `fc_temp`, `fc_rh`, `fc_wind`, `fc_u`, `fc_v`, `fc_wind_mean`, `fc_u_mean`, `fc_v_mean`, `fc_precip_sum`, `fc_dtemp`, `fc_dwind`, `has_fc` | Giá trị dự báo tại t+h và trung bình (tổng, với mưa) trên t+1…t+h. Mốc ≤ 18 giờ dùng `day1`, xa hơn dùng `day2`, để bản dự báo chắc chắn đã phát hành trước giờ t (kể cả vài giờ chờ công bố) |
| Lịch của **giờ đích** t+h | `hour_local`, `hour_sin`, `hour_cos`, `dow`, `is_weekend` | Giờ địa phương: UTC+7, riêng MY/SG/PH là UTC+8 |
| Trạm | `station_idx` | `StringIndexer` trên `series_id` trong pipeline, là biến phân loại; các điểm cùng ô CAMS có chung một chỉ số |

Mọi lag, cửa sổ, trung bình cùng giờ và nhãn tính trong **một** lần sắp xếp theo (trạm, giờ); bảng điểm (CAMS + thời tiết, nhỏ) được broadcast vào bảng lớn. Bảng trạm × giờ chỉ bị shuffle một lần, thay vì mỗi lag một phép join như bản đầu.
Đặc trưng cùng giờ cho model biết mức gần đây của chuỗi tại giờ đích. Không có nó, ở mốc 12–24 giờ model kéo dự báo về mức trung bình của kỳ train; khi đổi mùa mức đó đã cũ, nên dự báo lệch và khoảng dự báo hụt.
Thời tiết **đã xảy ra** chỉ lấy tại t, không lấy tại t+h: lúc chạy thật chưa ai biết. Thông tin về giờ đích chỉ đến từ các bản dự báo đã phát hành (`fc_*`).
Thử trên ba giai đoạn của năm 2024 nằm trước kỳ test (4–5, 6–10/8, 10/8–18/10), MAE trung bình: thêm ô lân cận và mức nền giảm 2,6 % ở 3 giờ, 3,6 % ở 6 giờ, 2,2 % ở 12 giờ, không đổi ở 24 giờ; thêm dự báo thời tiết giảm tiếp 2,0 % ở 6 giờ, 3,4 % ở 12 giờ, 1,8 % ở 24 giờ, và 6,5–9,9 % ở các giờ PM2.5 ≥ 35,5. Nếu biết trước thời tiết thật (không thể có khi chạy) thì mốc 24 giờ giảm 7,2 %: đó là trần của hướng này. Thời tiết 24 giờ qua (gió, mưa, nhiệt) không giúp thêm nên không dùng.
Từ vòng 3, **tháng không còn là đặc trưng** (`month_sin`, `month_cos` vẫn được tính để model cũ chạy được). Với một năm dữ liệu, các tháng của kỳ test (10–12) và của những giờ dự báo sau khi dữ liệu kết thúc chưa từng có trong kỳ train, nên cây chia theo tháng là chia theo năm 2024 cụ thể. Trên dữ liệu thật, bỏ hai cột này giảm MAE 0–1 % ở mốc 6–24 giờ và tới 6 % ở các giờ PM2.5 ≥ 55,5; bỏ thêm thứ trong tuần thì không cải thiện, nên giữ. `--drop-features` dùng để thử bỏ cột khác.
Thiếu giá trị được thay bằng hằng số (−1; nhiệt độ −99) vì cây của Spark không xử lý NaN.

## 5. Mục tiêu, ứng viên và cách chọn

* Model dự báo mức thay đổi so với hiện tại, theo một trong hai mục tiêu:
  * `delta = PM2.5(t+h) − PM2.5(t)`, dự báo `= PM2.5(t) + delta dự báo`;
  * `logratio = log(1 + PM2.5(t+h)) − log(1 + PM2.5(t))`, dự báo `= (1 + PM2.5(t))·e^(dự báo) − 1`: thay đổi tương đối, hợp với PM2.5 vốn lệch phải và biến động theo tỉ lệ.
  Dự báo luôn ≥ 0. Persistence (giữ nguyên giá trị hiện tại) là mốc model phải thắng.
* **6 ứng viên:** `GBTRegressor`, `RandomForestRegressor`, hoặc **trung bình của hai model** (`ens`, không cần fit thêm) × `delta` hoặc `logratio`. Ứng viên có MAE nhỏ nhất trên kỳ hiệu chỉnh được giữ, **riêng cho từng mốc** (`--select-at each`, mặc định). `--select-at 6` chỉ so ở mốc 6 giờ rồi dùng lại cho các mốc khác: ít lần fit hơn, đổi lại có thể chọn sai ở mốc xa. `--no-ensemble` bỏ ứng viên trung bình.
  Lý do có `ens`: trên kỳ hiệu chỉnh GBT và RF chỉ chênh nhau 1–3 %, ngang mức nhiễu do lấy mẫu ngẫu nhiên, nhưng trên kỳ test (xa kỳ train hơn) GBT kém RF khoảng 10 % ở mốc 12–24 giờ. Trên dữ liệu giả lập, trung bình hai model tốt nhất trên kỳ hiệu chỉnh ở mọi mốc. Trên dữ liệu thật ba năm (mục 10), `ens` thắng trên kỳ hiệu chỉnh ở cả 5 mốc, hơn model đơn tốt nhất 0,7–2,4 %. Lần chạy đó chỉ thử mục tiêu `logratio` (thắng `delta` ở 4/5 mốc trên dữ liệu 2024) để giảm một nửa thời gian train.
* **Chốt chặn baseline:** model đã chọn được so với hai cách đoán đơn giản trên kỳ hiệu chỉnh: persistence (`pm25`) và mức thường gặp cùng giờ (`pm25_samehour`). Nếu một baseline có MAE thấp hơn, mốc đó triển khai baseline: `meta.json` ghi `fallback`, ES ghi `model_name = baseline/<tên>`, phân vị conformal tính trên sai số của baseline. Model vẫn được lưu để xem lại.
* **Cỡ cây theo từng mốc** (`tree_params`; `meta.json → horizons.{h}.tree_params`). Mốc càng xa nhãn càng nhiễu, cây lớn sẽ học cả nhiễu. Mốc 1–3 giờ: GBT 150 cây, sâu 6, bước 0,1, lá ≥ 50 dòng. Mốc ≥ 6 giờ: GBT 150 cây, sâu 4, bước 0,05, lá ≥ 200 dòng. RF: 60 cây, sâu 12 (24 giờ: sâu 10), lá ≥ 20 dòng. Mỗi nút chỉ xét một phần ba số đặc trưng, `subsamplingRate = 0,8`. So với cấu hình cũ (60 cây sâu 5, RF sâu 8), trung bình GBT + RF tốt hơn khoảng 1 % trên các giai đoạn thử. `--max-iter`, `--max-depth`, `--step`, `--min-leaf`, `--rf-depth` đặt chung cho mọi mốc.
* GBT dùng loss `squared`. Loss `absolute` của Spark (`--loss absolute`) chỉ để so sánh: mỗi cây sau cây đầu chỉ dịch dự báo tối đa `stepSize`, nên học chậm.
* `maxBins = max(32, số trạm + 2)`: `station_idx` là biến phân loại, Spark yêu cầu `maxBins` ≥ số giá trị của nó. Với mặc định 32 như notebook 02, dữ liệu trên 31 trạm báo lỗi `DecisionTree requires maxBins …` (catalog ASEAN có 43 trạm).
* Sau khi chấm điểm, ứng viên đã chọn được **train lại trên mọi dòng có nhãn** (train + hiệu chỉnh + test) rồi mới lưu, để model triển khai đã thấy những tuần gần nhất (với `ens` là train lại cả hai model). Chỉ số trong `meta.json` và phân vị conformal vẫn của bản train trên kỳ train. Tắt bằng `--no-refit`.
* **Số partition khi fit** (`--fit-partitions`, mặc định = số core của job): dữ liệu fit được `coalesce` về số core. Cây của Spark chạy một task cho mỗi partition ở mỗi tầng của mỗi cây; với 2 core, 8 partition chỉ thêm hàng nghìn task nhỏ. Trên dữ liệu thử, một lần fit nhanh gấp khoảng 2 lần (GBT 33 s còn 14 s, RF 7 s còn 4 s); cả lần train từ 546 s còn 393 s dù thử thêm ứng viên `ens`.

## 6. Chia dữ liệu và chống rò rỉ

* Theo thời gian, không xáo: `train | calibration (15 %) | test (20 %)`, hoặc theo ngày với `--cal-start` và `--test-start`. Khi có từ hai năm dữ liệu, nên để kỳ test tròn một năm: đủ mùa mưa và mùa khô. Không dùng `CrossValidator`/`TrainValidationSplit` vì chúng chia ngẫu nhiên.
* **Purge:** nhãn nằm ở t+h, nên một dòng train chỉ được giữ nếu `t + h` < đầu kỳ hiệu chỉnh (tương tự giữa hiệu chỉnh và test).
* Kỳ hiệu chỉnh dùng để chọn ứng viên, tính phân vị conformal và chọn ngưỡng cảnh báo. Kỳ test chỉ dùng một lần để chấm điểm. Điểm trùng chuỗi (mục 3) không nằm trong kỳ hiệu chỉnh và kỳ test.
* 26 test tự động (`tests/ml/test_features.py`): **sửa mọi dữ liệu chưa biết tại t (số đo sau t, dự báo phát hành sau t) thì không đặc trưng nào tại t được đổi**; ô lân cận khớp cách tính tay, kể cả hướng gió; dự báo thời tiết đúng giờ đích và đúng bản đã phát hành; điểm trùng chuỗi dùng chung tên và không tự làm hàng xóm của mình; chia kỳ theo ngày; lag qua giờ thiếu; lag và nhãn bằng window khớp đúng phép join theo giờ trên dữ liệu thiếu ngẫu nhiên; nhãn đúng giờ t+h; cửa sổ trượt không thấy tương lai; trung bình cùng giờ khớp cách tính tay trên dữ liệu thiếu ngẫu nhiên, chỉ dùng giờ ≤ t và đúng giờ trong ngày; dự phòng khi thiếu lịch sử; chốt chặn baseline; purge; ánh xạ trạm; tìm điểm trùng chuỗi (không nhầm chuỗi thiếu một giờ, lệch một giá trị hay lệch giờ); CAMS lấy đúng điểm ánh xạ, và số CAMS của giờ đích chỉ để so sánh chứ không phải đầu vào; giờ địa phương; hai mục tiêu biến đổi qua lại không lệch; khoảng và xác suất nhất quán; phân vị theo nguồn; phân vị triển khai chỉ lấy từ những ngày gần nhất; thang sai số đọc được `meta.json` của mọi phiên bản; đường dẫn model tương đối; AQI khớp `normalizer.py`.

## 7. Khoảng dự báo, xác suất và ngưỡng cảnh báo

1. Trên kỳ hiệu chỉnh: phần dư chuẩn hoá `r = (y − ŷ) / s`, với `s = ŷ + pm25_std24 + 5`: chính dự báo, cộng độ lệch chuẩn PM2.5 của 24 giờ qua, cộng 5 µg/m³. Sai số lớn hơn khi ô nhiễm cao và khi chuỗi đang dao động mạnh. Bản v3 dùng `ŷ + 5`; trên dữ liệu thật, thêm `pm25_std24` cho điểm khoảng (interval score) tốt hơn ở cả 5 mốc, và với các dự báo ≥ 55,5, độ phủ ở mốc 12–24 giờ tăng 2,5–4,4 điểm phần trăm (thử 5 cách chia, đây là cách đơn giản nhất trong nhóm tốt nhất). Bản đầu dùng `pm25_mean24 + 5`. `meta.json → scale` (`column`, `plus`, `floor`) cho biết model dùng cách nào; `score_pm25.py` đọc trường này nên model cũ vẫn chạy.
2. Lưu 99 phân vị của `r` (1 % … 99 %) **riêng cho từng nguồn** (`openaq`, `open_meteo`) khi nguồn đó có ≥ 200 dòng hiệu chỉnh (`--min-group-rows`), cộng một bộ gộp `all` để dự phòng. Trạm đo thật có nhiễu cục bộ mà điểm CAMS không có, nên dùng chung một bộ phân vị sẽ làm khoảng của trạm thật quá hẹp.
3. Khoảng 80 % = `ŷ + s·[q10, q90]` (cắt dưới tại 0); 90 % = `ŷ + s·[q5, q95]`.
4. `P(PM2.5 ≥ τ)` = tỉ lệ phân vị `r ≥ (τ − ŷ)/s`, giới hạn trong [0,01; 0,99].
5. Ngưỡng quyết định cho `alert_unhealthy` chọn trên kỳ hiệu chỉnh theo F-beta (`--alert-beta`, mặc định 1). Beta = 2 coi bỏ sót một đợt ô nhiễm nặng hơn báo nhầm; đây là lựa chọn của nhóm.
6. **Hiệu chỉnh mới nhất khi triển khai** (`--deploy-calibration recent`, mặc định). Chỉ số test ở trên dùng phân vị và ngưỡng của kỳ hiệu chỉnh, nên là số ngoài mẫu. Nhưng model triển khai dự báo những giờ sau khi dữ liệu kết thúc, cách kỳ hiệu chỉnh nhiều tháng. Vì vậy, sau khi chấm điểm, bộ mà `score_pm25.py` dùng (`residual_quantiles`, `decision_threshold_unhealthy`) được tính lại từ dự báo trên kỳ test của model chỉ học kỳ train:
   * **phân vị** lấy từ **30 ngày gần nhất** (`--deploy-days`; 0 = cả kỳ test). Phát lại năm 2026 từng tháng (4–12), khoảng 80 % phủ trung bình 80,0–80,3 % ở cả 5 mốc; lấy từ đầu năm tới lúc đó chỉ phủ 77–78 %, 90 ngày phủ 79–80 %. Từng tháng riêng lẻ vẫn dao động 74–86 %;
   * **ngưỡng cảnh báo** chọn trên cả kỳ test với các phân vị đó, vì nhiều tháng có rất ít giờ ≥ 55,5. Chọn ngưỡng trên 30 ngày làm F1 ở mốc 12–24 giờ giảm khoảng 0,01.
   `meta.json → deploy_calibration` ghi hai cửa sổ này. Bộ của kỳ hiệu chỉnh vẫn lưu (`residual_quantiles_cal`, `decision_threshold_unhealthy_cal`). `--deploy-calibration cal` giữ cách cũ. Cách chọn 30 ngày dựa trên năm 2026, nên nó chỉ ảnh hưởng bộ triển khai, không ảnh hưởng số nào ở mục 10.

## 8. Đầu ra

**HDFS** (đúng §4 "theo phiên bản model"):

```
hdfs://namenode:9000/models/pm25_forecast/
  LATEST                      # phiên bản score dùng mặc định
  {version}/meta.json         # đặc trưng, station_map, phân vị, chỉ số, feature importance
  {version}/h1/ h3/ h6/ ...   # PipelineModel từng mốc; với ens: h6/gbt/ và h6/rf/
```

`meta.json → horizons.{h}` có `model` (`gbt`, `rf` hoặc `ens`), `target`, `paths` (từ vòng 3 là đường dẫn tương đối trong thư mục phiên bản, ví dụ `h12/gbt`, nên có thể chép model giữa HDFS và đĩa local), `cal_mae` (từng ứng viên), `fallback` (tên baseline nếu model thua, không thì `null`), `model_cal_mae`, `baselines_cal_mae`, `residual_quantiles` và `decision_threshold_unhealthy` (bộ triển khai, mục 7.6), `deploy_calibration`, `residual_quantiles_cal` và `decision_threshold_unhealthy_cal` (bộ của kỳ hiệu chỉnh), `metrics_test` (MAE, RMSE, R², MAE của persistence, của mức cùng giờ và của khí hậu, kỹ năng so với persistence và với mức cùng giờ, MAE lúc PM2.5 ≥ 55,5, độ phủ 80/90 %, Brier, precision/recall cảnh báo), `metrics_by_source`, `metrics_by_station` (MAE, MAE của persistence và của mức cùng giờ, độ phủ, PM2.5 trung bình của từng chuỗi), `reliability`, `metrics_by_month` (sai số và độ phủ từng tháng của kỳ test), `tree_params`, `feature_importance`: đủ cho màn "Giám sát mô hình". `data.duplicate_series` ghi các điểm trùng chuỗi, `data.wxf` ghi bảng dự báo thời tiết đã dùng, `neighbours` ghi vị trí các ô lân cận để `score_pm25.py` tính lại đúng như lúc train. Với `--save-test-predictions`, thư mục phiên bản có thêm `test_predictions/h{h}` (Parquet: dự báo, khoảng và số thật của từng giờ test), dùng để vẽ báo cáo mà không phải train lại.

**Elasticsearch `aqi_forecast_spark`** (một document cho mỗi trạm × mốc × giờ phát hành; index `aqi_forecast` là của `forecast_live.py`, mục 15):

| Trường | Kiểu | Ghi chú |
|---|---|---|
| `forecast_id` | keyword | `_id` = `{station_id}_{issued_at}_h{h}`, chạy lại cùng giờ thì ghi đè (upsert) |
| `station_id`, `country`, `city`, `region`, `source` | keyword | |
| `location` | geo_point | `{lat, lon}` như các index khác |
| `issued_at`, `target_time` | date | UTC ISO-8601 |
| `horizon_h` | integer | |
| `pm25_now`, `pm25_pred`, `pm25_lo80`, `pm25_hi80`, `pm25_lo90`, `pm25_hi90` | double | µg/m³ |
| `p_usg`, `p_unhealthy` | double | 0,01–0,99 |
| `alert_unhealthy` | boolean | |
| `aqi_pred` / `aqi_level_pred` | integer / keyword | |
| `model_version`, `model_name` | keyword | `model_name` ví dụ `ens/logratio`; `baseline/persistence` khi chốt chặn bật |
| `is_simulated` | boolean | luôn `false`: Parquet của lớp batch không chứa bản ghi giả lập (§7.1) |

`score_pm25.py` tự PUT index template `aqi_forecast_spark_tpl` (mapping `geo_point` và `date`) trước khi ghi.
Trên Kibana: tạo data view `aqi_forecast_spark`, trường thời gian `target_time`.

**Tuỳ chọn** `--save-parquet hdfs://namenode:9000/data/parquet/forecast/`: lưu dự báo theo `issued_date/issued_hour`, để so dự báo hôm qua với thực đo. `--save-jsonl <file>`: ghi mọi document ra một file JSON từng dòng trên driver (ví dụ `/opt/data/ml/forecast.jsonl`, tức `data/ml/` trong repo); dùng cùng `--dry-run` để chạy đủ vòng mà không cần ES.

## 9. Cách chạy (PowerShell, tại thư mục gốc repo)

**Chạy thử trọn vòng trên một máy, một lệnh.** `spark/jobs/ml/run_local.ps1` chỉ cần Docker Desktop: bật `aq-spark-master`, cài numpy, chạy test, tải một năm dữ liệu Open-Meteo thật bằng `ingestion/fetch_openmeteo_asean.py`, đổi sang Parquet theo contract (`prep_openmeteo.py`), train rồi score `--dry-run`. Spark chạy local trong container nên không cần HDFS, Kafka hay ES. Log và bảng kết quả ở `data/ml-runs/<run-id>/`, model ở `data/ml/models/` (đều bị git bỏ qua).

```powershell
powershell -ExecutionPolicy Bypass -File spark/jobs/ml/run_local.ps1
# chỉ một số bước, ví dụ tải dữ liệu rồi dừng; hoặc train nhanh hơn với một mục tiêu
powershell -ExecutionPolicy Bypass -File spark/jobs/ml/run_local.ps1 -Steps start,numpy,tests,fetch
powershell -ExecutionPolicy Bypass -File spark/jobs/ml/run_local.ps1 -Steps prep,train,score -TrainArgs "--targets logratio"
```

Đây là đường chạy thử. Trên cụm, model đọc Parquet do lớp batch ghi, như các bước dưới.

Cần profile `hdfs` + `spark` (+ `serving` khi ghi ES). Job dùng tối đa 2 core / 1 GiB như các job khác.

**0. numpy trên driver.** `pyspark.ml` cần numpy. Nếu job báo thiếu numpy, chọn một trong hai cách:

```powershell
# A. cài vào spark-master (cài lại nếu container bị tạo lại)
docker exec -u root aq-spark-master python3 -m pip install numpy
# B. chạy trong container Jupyter (đã có numpy), Spark cục bộ 2 core
docker compose --profile jupyter up -d
docker exec -it aq-jupyter spark-submit --master local[2] --driver-memory 3g /opt/spark-jobs/ml/train_pm25.py <tham số như bước 2>
```

Executor không chạy Python nên không cần cài gì trên `spark-worker`.

**1. Test:**

```powershell
docker exec aq-spark-master /opt/spark/bin/spark-submit --master local[2] /opt/tests/ml/test_features.py
```

**2. Train.** Đọc thẳng `/data/parquet/aq` và `/data/parquet/wx` của lớp Batch, đó là giá trị mặc định của `--aq` và `--wx`. Chưa có hai thư mục này thì publish trước (README gốc, bước 4b).

```powershell
docker exec -it aq-spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 --total-executor-cores 2 --executor-memory 1g `
  /opt/spark-jobs/ml/train_pm25.py --countries VN --targets logratio
```

Đã chạy đúng giới hạn này (worker 4 nhân / 3 GB, job 2 nhân, executor 1 GB, driver 1 GB) trên một cụm Spark 3.5.3 dựng riêng, với 537.624 giờ số liệu (`dataset/` cộng 13 trạm giả lập cho đủ tải): 5 mốc hết 42 phút. Tránh lúc 07:30: Speed Layer và job này đã dùng hết 4 nhân nên `batch-daily` không chạy được.

Có dữ liệu OpenAQ trong HDFS thì thêm `--label-source openaq --no-latest --version openaq` để học và thi trên số đo của các trạm `OAQ-…`, không đụng tới model đang dùng. Mỗi mốc in thêm một dòng so model, cách giữ nguyên số hiện tại và CAMS ở cùng các giờ (`meta.json → horizons.{h}.metrics_by_source.openaq.against_cams`).

Tham số hay dùng: `--since/--until YYYY-MM-DD`, `--label-source openaq`, `--select-at 6` hoặc `--targets logratio` (nhanh hơn khi dữ liệu lớn), `--models gbt` (chỉ GBT), `--horizons 6` (một mốc), `--no-refit` (bớt khoảng 45 % thời gian, model lưu lại chỉ học kỳ train), `--sample-frac 0.3` (khi thiếu RAM), `--wx ""` (không dùng thời tiết), `--no-latest` (thử nghiệm, không đổi `LATEST`). `--deploy-days 30` là số ngày gần nhất dùng để tính khoảng dự báo khi triển khai (mục 7.6).

**3. Score.** Chạy thử, in document ra màn hình:

```powershell
docker exec -it aq-spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 --total-executor-cores 2 --executor-memory 1g `
  /opt/spark-jobs/ml/score_pm25.py --countries VN --dry-run
```

Bỏ `--dry-run` để ghi vào ES. Dữ liệu lịch sử thì dùng `--as-of 2024-03-31T23:00:00Z` để phát hành dự báo tại một giờ cụ thể. `--wx` phải giống lúc train. `--save-jsonl /opt/data/ml/forecast.jsonl` giữ lại mọi document trong `data/ml/`.

**Không có Docker.** Lần chạy trên dữ liệu thật ở mục 10 dùng Spark 3.5.3 ở chế độ local (2 core, driver 4 GB), đọc và ghi file trên đĩa, không cần HDFS, Kafka hay ES. Cần Java 17 và `pip install pyspark==3.5.3 numpy`; trên Windows thêm `winutils.exe` và `hadoop.dll` (Hadoop 3.3) trong `%HADOOP_HOME%\bin`. Cách này đã chạy trên Linux, chưa thử trên Windows. Thay `<repo>` bằng đường dẫn tuyệt đối của repo, dùng dấu `/`:

```powershell
# dữ liệu 2024 đến nay + dự báo thời tiết đã lưu; chỉ cần Python, 20–40 phút vì Open-Meteo giới hạn lượt gọi
python spark/jobs/ml/fetch_history.py
spark-submit --master local[2] --driver-memory 4g spark/jobs/ml/prep_openmeteo.py `
  --in data/openmeteo --out file:///<repo>/data/ml/parquet --start 2024-01-01 --end 2026-12-18
spark-submit --master local[2] --driver-memory 5g spark/jobs/ml/train_pm25.py `
  --aq file:///<repo>/data/ml/parquet/aq --wx file:///<repo>/data/ml/parquet/wx `
  --wxf file:///<repo>/data/ml/parquet/wxf --countries VN --targets logratio `
  --since 2024-01-01 --until 2026-12-19 --cal-start 2025-07-01 --test-start 2026-01-01 `
  --save-test-predictions --model-root file:///<repo>/data/ml/models --version real2026-r4
spark-submit --master local[2] --driver-memory 3g spark/jobs/ml/score_pm25.py `
  --aq file:///<repo>/data/ml/parquet/aq --wx file:///<repo>/data/ml/parquet/wx `
  --wxf file:///<repo>/data/ml/parquet/wxf --countries VN `
  --model-root file:///<repo>/data/ml/models --version real2026-r4 --as-of 2026-12-17T23:00:00Z `
  --dry-run --save-jsonl data/ml/forecast.jsonl
```

Một lần train đủ 5 mốc trên 519.840 giờ mất khoảng 64 phút với 2 core và driver 5 GB (vòng 3 mất 11 phút trên một năm dữ liệu với cây nhỏ hơn). `meta.json` lưu đường dẫn model tương đối, nên chép thư mục model sang máy khác là chạy được lệnh cuối mà không phải train lại.

**Khi dự báo cho lúc này** (không phải dữ liệu lịch sử), model train với `--wxf` cần dự báo thời tiết mới: chạy `python spark/jobs/ml/fetch_history.py --live` rồi `prep_openmeteo.py` trước `score_pm25.py`. Thiếu bước này job vẫn chạy nhưng in cảnh báo, và dự báo kém đi. Nếu nhóm chưa muốn thêm nguồn dữ liệu này vào pipeline, train không có `--wxf`.

## 10. Kết quả trên dữ liệu thật, test cả năm 2026

Dữ liệu: Open-Meteo, 20 điểm Việt Nam, 1/1/2024–18/12/2026 (519.840 giờ), 15 chuỗi PM2.5 khác nhau (mục 3), kèm dự báo thời tiết đã phát hành. Train đến 30/6/2025, hiệu chỉnh 7–12/2025, **test 1/1–18/12/2026**: gần trọn một năm, đủ mùa mưa và mùa khô. Năm 2026 không được dùng để chọn đặc trưng, tham số, ứng viên hay ngưỡng. Kết quả đầy đủ của lần chạy (theo tháng, theo chuỗi, dự báo mẫu, model) nằm trong `data/` nên không vào Git; điểm của lần chạy lại ngày 23/12 có trong `models/pm25_forecast/spark-2026-12-23.json`.

| Mốc | MAE vòng 4 (µg/m³) | Cấu hình vòng 3, cùng dữ liệu | Persistence | Mức cùng giờ | Hơn cách đoán đơn giản tốt nhất | Độ phủ 80 % | Brier P(≥ 55,5) (tần suất) |
|---|---|---|---|---|---|---|---|
| 1 giờ | 1,85 | 1,90 | 2,72 | 10,53 | 32 % | 0,80 | 0,012 (0,089) |
| 3 giờ | 4,49 | 4,74 | 6,73 | 10,53 | 33 % | 0,80 | 0,028 (0,089) |
| 6 giờ | 6,83 | 7,17 | 10,80 | 10,53 | 35 % | 0,80 | 0,043 (0,089) |
| 12 giờ | 8,21 | 8,53 | 14,33 | 10,53 | 22 % | 0,81 | 0,052 (0,089) |
| 24 giờ | 8,58 | 8,86 | 9,93 | 10,52 | 14 % | 0,82 | 0,054 (0,089) |

* **So với vòng 3 trên cùng kỳ test** (code vòng 3 train lại trên ba năm dữ liệu; kỳ test của nó chỉ lệch vài giờ đến một ngày rưỡi ở đầu kỳ): MAE giảm 3,0 / 5,3 / 4,7 / 3,8 / 3,2 % ở 1 / 3 / 6 / 12 / 24 giờ. Vòng 4 tốt hơn ở cả 15 chuỗi tại 1–6 giờ, 13/15 chuỗi tại 12 giờ, 14/15 tại 24 giờ. F1 của cảnh báo tăng 0,001–0,022, Brier tốt hơn ở mọi mốc.
* **Đừng so thẳng với bảng số cũ** (MAE 7,69 ở 6 giờ, test 10–12/2024): khác kỳ test và khác lượng dữ liệu train.
* **Dự báo thời tiết đóng góp bao nhiêu:** train lại không có `--wxf`, MAE là 6,88 / 8,36 / 8,80 ở 6 / 12 / 24 giờ. Tức là dự báo thời tiết giảm thêm 0,7 / 1,8 / 2,6 %; phần còn lại đến từ ô lân cận, mức nền và cỡ cây. Precision cảnh báo tăng 3–4 điểm phần trăm ở các mốc này, recall giảm 2–3 điểm. Nếu nhóm chưa muốn thêm nguồn này vào pipeline, model không có nó vẫn hơn vòng 3.
* Lúc PM2.5 ≥ 55,5 (12.522 giờ), model sai 5,2 / 13,8 / 23,3 / 30,0 / 31,7 µg/m³, persistence 7,6 / 18,1 / 28,7 / 39,3 / 27,4. Ở 24 giờ model vẫn thua persistence, và ở 6–24 giờ kém cấu hình vòng 3 khoảng 3–5 %: model vòng 4 thận trọng hơn, ít báo nhầm hơn nhưng kéo đỉnh về mức thường gặp nhiều hơn. Khi cần quyết định cảnh báo, dùng `p_unhealthy` và ngưỡng, không so `pm25_pred` với 55,5.
* Cảnh báo theo xác suất (ngưỡng của kỳ hiệu chỉnh), precision/recall: 0,91/0,93 ở 1 giờ, 0,83/0,78 ở 3 giờ, 0,70/0,69 ở 6 giờ, 0,59/0,63 ở 12 giờ, 0,60/0,62 ở 24 giờ. Ngưỡng triển khai: 0,40 / 0,30 / 0,25 / 0,25 / 0,20.

## 11. Giới hạn đã biết

* Điểm Open-Meteo là đầu ra của CAMS: mọi số ở mục 10 đo khả năng dự báo lại CAMS, không phải sai số so với không khí thật. Điểm ở trạm đo thật: mục 16.
* **Đỉnh ô nhiễm ở 12–24 giờ** còn bị hụt. Ví dụ ngày 13/12/2026 tại `VN-HN-002`, PM2.5 lên 88 µg/m³ còn dự báo trước 24 giờ cao nhất 43. Hướng tiếp theo: độ cao lớp biên trong dự báo thời tiết, đặc trưng Tết và ngày lễ, và trạm đo thật.
* **Độ phủ 80 % đúng tính trung bình, không đúng ở mọi nơi.** Ở mốc 6 giờ, theo tháng từ 0,76 đến 0,85; theo chuỗi từ 0,71 (Thái Nguyên) đến 0,89 (Vũng Tàu). Vẫn cần train lại hằng tuần và theo dõi `coverage80` trên màn giám sát.
* **Model có `--wxf` cần dự báo thời tiết mới mỗi lần score.** Lớp batch của nhóm chưa ghi `parquet/wxf`; hiện phải chạy `fetch_history.py --live` và `prep_openmeteo.py` (mục 9).
* **Thời tiết trên HDFS chỉ có những tháng đã đủ.** Bản Spark dự báo cho giờ mới nhất sẽ thiếu thời tiết của tháng đang chạy; `score_pm25.py` vẫn chạy và in cảnh báo. `forecast_live.py` không bị vì tự lấy từ Open-Meteo.
* **Bộ nhớ:** train được trong 1 GB mỗi executor nhờ `--tree-memory-mb 64` (mặc định của job). Mức 256 MB mặc định của MLlib làm hai task cùng lúc vượt phần nhớ trống, và rừng cây dừng với `Java heap space`. Nếu dữ liệu lớn hơn nhiều mà vẫn thiếu RAM: `--since` gần hơn, `--sample-frac`, hoặc `--max-iter 60`.

## 12. Khác với notebook 02

Giữ: dự báo mức thay đổi, lag nối đúng giờ, so với persistence và khí hậu, GBT/RF, đường dẫn model của hợp đồng.
Thêm: thời tiết và CAMS tại điểm ánh xạ, mức thường gặp cùng giờ, 5 mốc, mục tiêu log, trung bình GBT + RF, chọn ứng viên trên kỳ hiệu chỉnh, chốt chặn baseline, ô lân cận và dự báo thời tiết cho giờ đích, chia 3 phần có purge, khoảng và xác suất conformal theo nguồn, `maxBins` theo số trạm, chạy bằng `spark-submit` (Jupyter không nằm trong profile `all`), ghi ES. Notebook vẫn dùng để khám phá; có thể `sys.path.append("/opt/spark-jobs/ml")` để dùng lại `features.py`.

## 13. Việc đã chốt và việc còn mở

Đã có trong `SCHEMA_CONTRACT.md` từ 25/12/2026: index `aqi_forecast` và `aqi_forecast_latest`, đường dẫn HDFS `/data/forecast/`.

Còn mở:

1. Điểm ở trạm đo thật (mục 16), rồi chọn nhãn train của model Spark: `all`, chỉ `openaq` hay chỉ `open_meteo`.
2. Bán kính ánh xạ trạm → điểm thời tiết (30 km) và beta của ngưỡng cảnh báo của model Spark.
3. Có thêm bảng `parquet/wxf` (dự báo thời tiết đã phát hành) vào lớp batch không. Hiện `forecast_live.py` tự lấy từ Open-Meteo.

## 14. Bản cuối ngày 25/12/2026 (LightGBM và hồi quy tuyến tính)

`pm25_model.py` viết bằng pandas, NumPy và LightGBM, chạy trên một máy, **không dùng Spark**: 15 chuỗi × 26.000 giờ vừa trong bộ nhớ, học xong trong 5 phút. `pm25_lightgbm.py` cho nó học và chấm điểm từ `dataset/`; `forecast_live.py` dùng nó mỗi giờ. Notebook [03_pm25_lightgbm.ipynb](../../notebooks/03_pm25_lightgbm.ipynb) chạy lại các bước này.

* **Cách đoán.** Mỗi mốc lấy trung bình, trên thang log, của ba dự báo:
  1. "Đường thẳng": ridge ba lớp, lớp sau học phần lớp trước còn sai. Lớp 1 riêng từng chuỗi (phạt 3000), lớp 2 riêng từng giờ trong ngày và gộp 15 chuỗi (phạt 100), lớp 3 riêng từng chuỗi ở từng giờ (phạt 3000).
  2. LightGBM học thẳng log1p(PM2.5 giờ đích) − log1p(hiện tại).
  3. LightGBM học phần đường thẳng còn sai.

  Hai LightGBM cùng cấu hình: 200 cây, 63 lá, tốc độ học 0,1, học sai số tuyệt đối.
* **Đặc trưng.** 105, riêng mốc 24 giờ là 120. Mới so với bản 24/12: PM2.5 và năm chất khác đã tăng giảm bao nhiêu trong đúng khung giờ này ở những ngày trước; ở mốc 24 giờ có thêm bản tin thời tiết mới hơn cho 18 giờ đầu. Lý do tách theo giờ: chuỗi CAMS ghép từ các lượt tính 00 và 12 UTC nên thường nhảy bậc lúc 7 giờ và 19 giờ Việt Nam.
* **Tự sửa sai.** Cộng thêm sai số trung bình của 60 ngày trước ở cùng giờ trong ngày: phần chung của 15 chuỗi, rồi phần riêng từng chuỗi, cả hai co về 0 khi ít dữ liệu. Chỉ dùng dự báo đã tới giờ đích tại lúc phát hành.
* **Khoảng dự báo và xác suất.** 99 phân vị của sai số trong 90 ngày trước, cùng giờ trong ngày, nhân với (dự báo + độ lệch chuẩn 24 giờ + 5). Ngưỡng cảnh báo là mức thấp nhất có F1 kém mức cao nhất không quá 0,005, chọn trên 8–12/2025.
* **Chia dữ liệu.** Học đến 30/6/2025 rồi chạy thử trên 7–12/2025 để có sai số ban đầu và ngưỡng; sau đó học lại trên toàn bộ dữ liệu trước 1/1/2026. Test 1/1–18/12/2026 như mục 10. Đặc trưng, tham số và ngưỡng chỉ chọn trên 2024–2025.

| Mốc | MAE Spark, chạy lại 23/12 | MAE bản 24/12 | MAE bản cuối | MAE khi PM2.5 ≥ 55,5 (Spark → cuối) | Độ phủ 80 % | Precision / recall | Ngưỡng |
|---|---|---|---|---|---|---|---|
| 1 giờ | 1,85 | 1,74 | **1,62** | 5,2 → 4,4 | 0,80 | 0,90 / 0,95 | 0,30 |
| 3 giờ | 4,50 | 4,18 | **3,90** | 13,8 → 11,0 | 0,80 | 0,78 / 0,88 | 0,30 |
| 6 giờ | 6,81 | 6,11 | **5,85** | 23,1 → 17,3 | 0,80 | 0,72 / 0,77 | 0,35 |
| 12 giờ | 8,21 | 7,36 | **7,11** | 30,1 → 21,8 | 0,80 | 0,63 / 0,75 | 0,30 |
| 24 giờ | 8,56 | 7,83 | **7,64** | 31,6 → 23,8 | 0,80 | 0,57 / 0,77 | 0,25 |

* **Mỗi phần giúp bao nhiêu.** So với Spark, MAE giảm 12,4 / 13,3 / 14,1 / 13,4 / 10,8 % ở 1 / 3 / 6 / 12 / 24 giờ. Riêng đặc trưng và đường thẳng theo giờ góp 6,2 / 5,3 / 2,1 / 0,6 / 0,3 điểm phần trăm, tự sửa sai góp 0,5 / 0,9 / 1,6 / 2,5 / 1,9; phần còn lại có từ bản 24/12.
* **Vẫn còn hụt đỉnh:** ở 24 giờ, khi PM2.5 ≥ 55,5, 85 % số giờ bị đoán thấp hơn thật và khoảng 80 % chỉ chứa 65 % số giờ đó. Đổi lại việc báo trước được nhiều hơn, precision ở 24 giờ giảm từ 0,61 (bản 24/12) xuống 0,57.
* **Cách chạy:** `python spark/jobs/ml/pm25_lightgbm.py`, khoảng 5 phút với 2 nhân và 1,4 GB RAM. Kết quả, gồm `dashboard.html`, nằm trong `data/ml/lightgbm/`.

## 15. Chạy mỗi giờ (`forecast_live.py`)

* **Số liệu.** Lấy theo thứ tự, nơi sau bổ sung và thay nơi trước: `dataset/` trong Git, Parquet của lớp Batch trên HDFS, số liệu các lần chạy trước (`data/forecast/inputs.parquet`), Open-Meteo. Open-Meteo cho các giờ mới nhất và dự báo thời tiết đã phát hành, thứ mà pipeline chưa lưu. Ba ngày gần nhất được hỏi lại mỗi giờ.
* **Dự báo.** Dùng đúng model và cách tính ở mục 14. Test `tests/ml/test_forecast.py` kiểm tra: phát hành cho giờ 23:00 UTC ngày 17/12/2026 ra đúng 100 dự báo mà kỳ chấm điểm đã ra.
* **Nhớ những gì đã phát hành.** `data/forecast/issued.parquet` giữ 100 ngày. Dự báo đã phát hành không bao giờ bị tính lại; tự sửa sai và khoảng dự báo dùng chính các dự báo đó. Giờ nào không có (mới bật, máy tắt) thì được tính bù và đánh dấu `is_replay`.
* **Trộn với dự báo của CAMS.** Open-Meteo cho sẵn dự báo của chính CAMS cho các giờ tới (`pm25_cams`). Số phát ra là trung bình có trọng số: `pm25_pred = (1 − cams_share) × pm25_model + cams_share × pm25_cams`. Mỗi mốc có một `cams_share` (0; 0,1; …; 1), chọn lại mỗi giờ sao cho sai số trên các kết quả thật 30 ngày qua thấp nhất. Chưa đủ 300 kết quả (khoảng hai ngày đầu) thì `cams_share = 0`, tức là đúng model đã chấm ở mục 14.
* **Khoảng dự báo** lấy từ sai số của các dự báo thật: ở cùng giờ trong ngày khi đã có 200 kết quả (khoảng hai tuần), trước đó ở mọi giờ khi có 200 kết quả (khoảng hai ngày), trước nữa thì từ các dự báo tính bù.
* **Chấm điểm.** Mỗi document được điền thực tế khi giờ đích đã qua; sai số chỉ tính sau 24 giờ, khi số của CAMS đã chốt. Dashboard so bốn cách: dự báo phát ra, riêng model, riêng CAMS, giữ nguyên số hiện tại.
* **Vì sao điểm chạy thật khác bảng ở mục 14.** CAMS tính lại hai lần mỗi ngày và công bố chậm khoảng 10 giờ; trước đó, các giờ mới nhất trên Open-Meteo chỉ là số tạm, do lượt tính cũ dự báo. Kỳ chấm điểm năm 2026 dùng số đã chốt làm đầu vào, vì Open-Meteo không lưu lại số tạm.

  Để biết ảnh hưởng, đã **giả lập** số tạm cho 20/8–17/12/2026: hai lượt tính liên tiếp lệch nhau khoảng 20–28 % (ước từ các bước nhảy lúc 00 và 12 giờ UTC trong chính dữ liệu). Bỏ 30 ngày đầu:

  | Mốc | Đầu vào đã chốt, như mục 14 | Đầu vào là số tạm: riêng model | Trộn với CAMS |
  |---|---|---|---|
  | 1 giờ | 1,29 | 3,34 | 3,17 |
  | 3 giờ | 3,06 | 3,95 | 3,24 |
  | 6 giờ | 4,62 | 4,89 | 3,27 |
  | 12 giờ | 5,68 | 5,79 | 3,30 |
  | 24 giờ | 6,20 | 6,36 | 3,33 |

  Cột cuối dựa vào giả định CAMS sai cỡ nào nên chỉ để tham khảo; khi cho CAMS sai gấp ba lần giả định, bản trộn vẫn gần như không kém riêng model ở mốc nào. Khoảng 80 % chứa 0,79–0,82 số giờ sau 30 ngày, nhưng chỉ khoảng 0,6 ở mốc 1 giờ trong ba ngày đầu. Điểm đúng là điểm trên dashboard Kibana sau vài tuần chạy thật.

## 16. CAMS đã có dự báo sẵn, model thêm được gì?

Open-Meteo cho sẵn dự báo PM2.5 của CAMS, và mọi điểm ở mục 10, 14 là so với chính CAMS. Vì vậy:

* **Ở 20 điểm Open-Meteo, không nói model đoán giỏi hơn CAMS.** "Thực tế" ở đó là số CAMS chốt lại sau, nên dự báo của CAMS vốn đã sát. `forecast_live.py` trộn hai bên, và dashboard chấm riêng từng bên.
* **Model thêm** khoảng dự báo, xác suất vượt ngưỡng và cảnh báo, đã kiểm tra trên cả năm 2026. CAMS chỉ cho một con số mỗi giờ.
* **Ở trạm đo thật**, số của CAMS là trung bình của một ô lưới khoảng 45 km, còn model học được từ chính số đo của trạm. Có hơn CAMS hay không thì phải đo:

```powershell
python spark/jobs/ml/real_stations.py     # hoặc bấm đúp spark/jobs/ml/tram_that.bat
```

Script tải số đo năm 2024 của các trạm OpenAQ ở Việt Nam trong danh mục của nhóm (bằng `ingestion/download_openaq_asean.py`), học trên tháng 1–9, thi trên tháng 10–12, rồi in độ lệch trung bình của sáu cách đoán. So trong từng nhóm:

| Nhóm | Các cách đoán |
|---|---|
| Không biết CAMS dự báo gì cho giờ đích | giữ nguyên số hiện tại · mức cùng giờ 7 ngày qua · **model** |
| Biết số của CAMS cho giờ đích | CAMS · CAMS đã chỉnh theo mức lệch 7 ngày qua · **model + CAMS** |

"model + CAMS" thấp hơn "CAMS đã chỉnh" nghĩa là model có ích ngay cả khi đã có CAMS. **Chưa có kết quả:** lúc viết không tải được dữ liệu OpenAQ, mới thử bằng số liệu giả lập cùng định dạng.
