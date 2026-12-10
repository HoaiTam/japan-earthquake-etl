---
task_id: "DEMO-01"
status: "In Progress"
week: 8
block: "K - QA & Release"
workstream: "Demo"
scope: "Core"
priority: "P0"
effort_hours: 4
assignee: "ThanhTris"
reviewer: "unassigned"
dependencies: ["QA-01", "MLQ-01", "MLI-04"]
---

# DEMO-01 - Chuẩn bị dữ liệu và kịch bản demo

## Giao việc hiện hành — 11/11/2026

- **Owner:** ThanhTris; **status:** In Progress.
- **Làm phần gì / dùng để làm gì:** Kịch bản demo.
- **Bắt đầu độc lập:** Soạn luồng source → lakehouse → ML → report và fallback có nhãn rõ.
- **Đầu ra và điều kiện Done:** Sau QA-01/MLQ-01/MLI-04: demo package với exact runs/query/pins, không chạy lại toàn catalog trên sân khấu.
- **Lịch:** chuẩn bị 11–15/11, nghiệm thu tuần9 16–22/11; xem
  [kế hoạch và setup](../WEEK_9_REPLAN_20261111.md). Giữ hard dependencies,
  scope/effort lịch sử; các mục tuần cũ dưới đây là lịch sử.

## Mục đích

Dùng để trình bày rõ giá trị của từng tầng dữ liệu và giảm rủi ro phụ thuộc mạng khi demo.

## Phạm vi công việc

Chọn daily/JMA evidence đại diện và một dataset/experiment nhỏ; chuẩn bị SQL, static report, ảnh/log, fixture/bundle fallback và thứ tự trình bày từ source đến HDBSCAN.

## Thành phần cần có

- **Đầu vào và contract:** [QA-01](./QA-01.md), [MLQ-01](./MLQ-01.md), [MLI-04](./MLI-04.md)
- **Phần triển khai:** Trình bày Bronze/Silver/Gold ngắn gọn rồi tập trung dataset manifest, feature, comparison, import gate và ML report.
- **Kết quả bàn giao:** Demo package và preflight checklist.
- **Kiểm thử và evidence:** Kiểm tra từng acceptance criterion, lưu lệnh chạy/log/report có thể lặp lại và cập nhật mục Evidence bên dưới.

## Deliverable

- Demo package và preflight checklist.

## Tiêu chí hoàn thành

- [x] Demo có fallback mạng/Drive/Colab và không phụ thuộc Power BI.
- [ ] mọi con số có run_id/query evidence.
- [x] không cần chạy lại 40 năm trên sân khấu.
- [x] Nêu rõ output là aftershock candidate, không phải dự đoán/quan hệ nhân quả.

## Hard dependency

- [QA-01](./QA-01.md)
- [MLQ-01](./MLQ-01.md)
- [MLI-04](./MLI-04.md)

## Cách triển khai và phối hợp

Có thể chuẩn bị interface, fixture, mock, test plan và tài liệu trước khi toàn bộ upstream chạy thật. Chỉ được chuyển sang `Done` khi hard dependency đã đạt và acceptance criteria được kiểm tra trên output phù hợp.

1. Xác nhận hard dependency và đọc contract/tài liệu liên quan.
2. Tạo branch mới từ `main`: `feat/demo-01-chuan-bi-du-lieu-va`.
3. Triển khai đúng phạm vi; dùng fixture nhỏ, xác định được và không phụ thuộc mạng cho unit test.
4. Chạy test/check phù hợp, đối chiếu acceptance criteria và cập nhật tài liệu nếu contract hoặc hành vi thay đổi.
5. Cập nhật `status`, `assignee`, `reviewer` và Evidence ngay trong file này khi mở PR hoặc hoàn tất review.

## Ranh giới

- Không tự mở rộng sang deliverable của task khác.
- Không đổi contract upstream trong PR implementation mà không cập nhật task contract liên quan và có review.
- Không commit secret, credential, payload nhạy cảm, data dump lớn hoặc artifact build không cần thiết.
- Không đánh dấu `Done` nếu chưa có evidence kiểm tra được.

## Theo dõi

- **Trạng thái:** In Progress
- **Assignee:** ThanhTris
- **Reviewer:** unassigned
- **Evidence / PR:** Đã chuẩn bị phần độc lập trên nhánh `feat/demo-01-chuan-bi-du-lieu-va` ([PR #135](https://github.com/HoaiTam/japan-earthquake-etl/pull/135)): manifest ghim 11 bằng chứng đại diện (`QA-01`..`QA-04`, `ORC-07`, `DAT-03` v4 release, `DAT-02`, `EXP-02`..`EXP-04`, `MLI-04`) tại [demo_package_manifest_v1.json](../../../config/demo/demo_package_manifest_v1.json), kịch bản trình bày 15–20 phút + 4 phương án fallback tại [DEMO-01_DEMO_PACKAGE.md](../../runbooks/DEMO-01_DEMO_PACKAGE.md), công cụ preflight fail-closed [demo-preflight.py](../../../scripts/demo-preflight.py) và unit tests [test_demo_preflight.py](../../../tests/test_demo_preflight.py). Giữ `In Progress` chờ nghiệm thu official của [EXP-02](./EXP-02.md)..[EXP-04](./EXP-04.md), [MLI-04](./MLI-04.md) và [MLQ-01](./MLQ-01.md) để chốt exact official runs/query/pins.
- **Bàn giao v2:** Đã đồng bộ `main` (`fc2c37e`, gồm `EVAL-01..05`). [Manifest demo](../../../config/demo/demo_package_manifest_v2.json) ghim đồng bộ `EXP-02` replay/`EXP-03`/`EXP-04`/`EXP-05`, [MLI-04](../../evidence/MLI-04_OFFICIAL_READBACK_20261124.json) (`#144`, `VERIFIED` đủ 8/8 shard `REPRODUCTION`: 6 baseline replay + 2 adaptive) và [MLQ-01](../../evidence/MLQ-01_E2E_20261125.json) (`#150`, `PASSED` 4 trace `REPRODUCTION` đại diện: 3 baseline + 1 adaptive, cùng 1 trace `WINDOW EXTENSION` `shard_00000`, reject và 12 query ID rerun), đưa preflight v2 lên `PASS_OFFICIAL_READY` (`verified_runs=17`, `pending_gates=0`). Đã cập nhật mục 1, bảng cổng official, bước 5–6, checklist mở tab trước giờ demo và các hàng fallback Docker/Power BI trong [DEMO-01_DEMO_PACKAGE.md](../../runbooks/DEMO-01_DEMO_PACKAGE.md) để tách rõ hai mẫu số (readback toàn bộ 8 shard `REPRODUCTION` của `MLI-04` vs 4 trace `REPRODUCTION` đại diện + 1 trace `WINDOW EXTENSION` của `MLQ-01`) và trỏ đúng tới `EXP-02_REPRODUCTION_REPLAY_FOR_EXP04.json` (tách rõ `EXP-02_OFFICIAL_REPRODUCTION.md` `#139` là tham chiếu Windows lịch sử), `EXP-03_OFFICIAL_REPRODUCTION.md`, `EXP-04_OFFICIAL_REPRODUCTION.md`, `MLI-04_OFFICIAL_READBACK_20261124.md` và `MLQ-01_E2E_20261125.json`; giữ mọi báo cáo pilot ở nhãn `DEVELOPMENT_ONLY` riêng cho nhánh fallback/tập offline và tách riêng fixture pending (`_pending_v2_manifest`) để giữ nguyên toàn bộ test âm/cô lập (namespace QA, `iceberg.dat03_unified_20261114`, thiếu pin cấp run, 12 `query_id` rerun phân biệt, từ chối shard Adaptive đơn lẻ). Giữ `DEMO-01` ở `In Progress` chờ chạy thử walkthrough 15–20 phút dùng đúng report/receipt official đã ghim cùng ít nhất một phương án dự phòng trước khi chốt `Done`. [Review #143 (shard EXTENSION)](https://github.com/HoaiTam/japan-earthquake-etl/pull/143#issuecomment-7102538242), [Review #143 (bằng chứng receipt MLQ-01)](https://github.com/HoaiTam/japan-earthquake-etl/pull/143#issuecomment-7127604628), [Review #143 (ràng buộc namespace)](https://github.com/HoaiTam/japan-earthquake-etl/pull/143#issuecomment-7131542575), [Review #143 (12 query IDs rerun)](https://github.com/HoaiTam/japan-earthquake-etl/pull/143#issuecomment-7136800289), [Review #143 (chốt ghim official sau #150)](https://github.com/HoaiTam/japan-earthquake-etl/pull/143#issuecomment-7154155429), [Review #143 (đường dẫn demo official)](https://github.com/HoaiTam/japan-earthquake-etl/pull/143#issuecomment-7159893072), [Review #143 (bước ML replay và walkthrough)](https://github.com/HoaiTam/japan-earthquake-etl/pull/143#issuecomment-7470166371), [Review #143 (tách phạm vi readback 8 shard và 5 trace E2E)](https://github.com/HoaiTam/japan-earthquake-etl/pull/143#issuecomment-7538061280).
- **Kỹ năng phù hợp:** Demo, communication, QA

## Checklist bàn giao

- [ ] Deliverable đã có trong repository hoặc môi trường demo.
- [ ] Acceptance criteria đã được kiểm tra.
- [ ] Test tự động đạt hoặc có evidence thủ công có thể lặp lại.
- [ ] Tài liệu/contract đã cập nhật nếu schema, flow, cấu hình hoặc hành vi thay đổi.
- [ ] Không chứa secret, dữ liệu nhạy cảm hoặc file build không cần thiết.
- [ ] P0/P1 có reviewer khác assignee xác nhận.

## Tài liệu liên quan

- [Kế hoạch 8 tuần](../README.md)
- [Các khối công việc](../WORK_BLOCKS.md)
- [Baseline MVP, KPI và Definition of Done](../../specs/MVP_SCOPE_KPI_AND_DOD.md)
