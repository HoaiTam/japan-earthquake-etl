---
task_id: "DEMO-02"
status: "In Progress"
week: 8
block: "K - QA & Release"
workstream: "Release"
scope: "Core"
priority: "P0"
effort_hours: 6
assignee: "HoaiTam"
reviewer: "unassigned"
dependencies: ["QA-01", "QA-02", "QA-04", "MLQ-01", "SEC-01", "DOC-01", "DEMO-01"]
---

# DEMO-02 - Rehearsal và tạo release candidate

## Giao việc hiện hành — 11/11/2026

- **Owner:** HoaiTam; **status:** In Progress.
- **Làm phần gì / dùng để làm gì:** Rehearsal/release candidate.
- **Bắt đầu độc lập:** Chuẩn bị checklist, phân vai và phương án demo offline.
- **Đầu ra và điều kiện Done:** Sau hard dependencies: ba người rehearsal 15–20 phút, chốt blocker/known limits; tag/publish cần quyền riêng.
- **Lịch:** chuẩn bị 11–15/11, nghiệm thu tuần9 16–22/11; xem
  [kế hoạch và setup](../WEEK_9_REPLAN_20261111.md). Giữ hard dependencies,
  scope/effort lịch sử; các mục tuần cũ dưới đây là lịch sử.

## Mục đích

Dùng làm cổng bàn giao cuối; Stretch không đạt không chặn release nếu toàn bộ Core đã đạt.

## Phạm vi công việc

Chạy rehearsal 15-20 phút, sửa blocker, đóng known issues, xác nhận checklist Core và gắn tag/commit demo sau phê duyệt.

## Thành phần cần có

- **Đầu vào và contract:** [QA-01](./QA-01.md), [QA-02](./QA-02.md), [QA-04](./QA-04.md), [MLQ-01](./MLQ-01.md), [SEC-01](./SEC-01.md), [DOC-01](./DOC-01.md), [DEMO-01](./DEMO-01.md)
- **Phần triển khai:** Chạy rehearsal 15-20 phút, sửa blocker, đóng known issues, xác nhận checklist Core và gắn tag/commit demo sau phê duyệt.
- **Kết quả bàn giao:** Release candidate, tag đề xuất và biên bản rehearsal.
- **Kiểm thử và evidence:** Kiểm tra từng acceptance criterion, lưu lệnh chạy/log/report có thể lặp lại và cập nhật mục Evidence bên dưới.

## Deliverable

- Release candidate, tag đề xuất và biên bản rehearsal.

## Tiêu chí hoàn thành

- [ ] Ba thành viên thực hiện được phần của mình.
- [ ] ETL E2E, ML E2E/reproducibility, recovery, security, docs và demo checklist đạt.

## Hard dependency

- [QA-01](./QA-01.md)
- [QA-02](./QA-02.md)
- [QA-04](./QA-04.md)
- [MLQ-01](./MLQ-01.md)
- [SEC-01](./SEC-01.md)
- [DOC-01](./DOC-01.md)
- [DEMO-01](./DEMO-01.md)

## Cách triển khai và phối hợp

Có thể chuẩn bị interface, fixture, mock, test plan và tài liệu trước khi toàn bộ upstream chạy thật. Chỉ được chuyển sang `Done` khi hard dependency đã đạt và acceptance criteria được kiểm tra trên output phù hợp.

1. Xác nhận hard dependency và đọc contract/tài liệu liên quan.
2. Tạo branch mới từ `main`: `feat/demo-02-rehearsal-va-tao-release-candidate`.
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
- **Assignee:** HoaiTam
- **Reviewer:** unassigned
- **Evidence / PR:** [Runbook rehearsal và checklist release](../../runbooks/DEMO-02_REHEARSAL.md), [mẫu biên bản](../../runbooks/DEMO-02_REHEARSAL_RECORD.md), helper kiểm cổng preflight không dùng `assert` [verify-rehearsal-preflight.py](../../../scripts/verify-rehearsal-preflight.py), Draft [PR #151](https://github.com/HoaiTam/japan-earthquake-etl/pull/151). Đã đồng bộ `main` (`fc2c37e`, gồm `EVAL-01..05` với danh mục 86 task, [MLI-03](./MLI-03.md) `#149`, [MLI-04](./MLI-04.md) `#144` và [MLQ-01](./MLQ-01.md) `#150` `Done`), chốt lệnh `PYTHON_BIN="${PYTHON_BIN:-python3}"`, tách rõ hai đường tập offline (pin `--manifest config/demo/demo_package_manifest_v1.json` → `"$RUN_DIR/preflight-pilot.json"` `PREPARED_PENDING_OFFICIAL_GATES`, report pilot `DEVELOPMENT_ONLY`) vs diễn tập official (pin `--manifest config/demo/demo_package_manifest_v2.json` → `"$RUN_DIR/preflight-official.json"` `PASS_OFFICIAL_READY`, [report MLI-04](../../evidence/MLI-04_OFFICIAL_READBACK_20261124.md) render theo SHA + [receipt MLQ-01](../../evidence/MLQ-01_E2E_20261125.json)), bắt buộc mỗi phiên tạo thư mục con mới dưới `staging/demo-02/` và tách cổng preflight (`exit 0` + kiểm trạng thái qua `verify-rehearsal-preflight.py` dùng `raise SystemExit("Preflight status mismatch")` hoạt động cả dưới `PYTHONOPTIMIZE=1`) khỏi bước mở/render báo cáo, đồng thời trỏ các phương án fallback (Power BI/ODBC, Docker/Trino, Drive/Colab) trong diễn tập official về đúng report/receipt official đã ghim (chỉ dùng `MLI-04_STATIC_REPORT.md` nhãn `DEVELOPMENT_ONLY` khi tập offline). Đã bổ sung regression tự động trong [test_documentation.py](../../../tests/test_documentation.py) cho đủ các lớp lỗi trên thư mục mới với `PYTHONOPTIMIZE=1` (`v1→pilot` và `v2→official` đạt; `v1→official`, `v2→pilot` và manifest không tồn tại đều thoát khác `0` và không render report). Khi nhánh chưa có manifest v2 (chờ `#143` merge), các ca v2 trong CI chạy bằng payload tổng hợp; đường v2 thật mới chỉ kiểm cục bộ trên bản ghép thử `a45c233` + `a18d865`. Chưa diễn tập ba người; giữ `NOT_RUN` trong biên bản đến khi có kết quả thực tế. Nghiệm thu còn chờ chốt và merge [DEMO-01 — Chuẩn bị dữ liệu và kịch bản demo](./DEMO-01.md) (`#143`), đồng bộ lại chỉ mục từ `main` và diễn tập thật ba thành viên (`@HoaiTam`, `@ThanhTris`, `@rosy179`). [Review #151 (tách offline và official)](https://github.com/HoaiTam/japan-earthquake-etl/pull/151#issuecomment-7136800321), [Review #151 (fallback Power BI)](https://github.com/HoaiTam/japan-earthquake-etl/pull/151#issuecomment-7159892830), [Review #151 (đồng bộ 86 task và pin manifest từng chế độ)](https://github.com/HoaiTam/japan-earthquake-etl/pull/151#issuecomment-7505424888), [Review #151 (chặn tái dùng preflight JSON phiên cũ)](https://github.com/HoaiTam/japan-earthquake-etl/pull/151#issuecomment-7538061500), [Review #151 (kiểm trạng thái không dùng assert dưới PYTHONOPTIMIZE=1)](https://github.com/HoaiTam/japan-earthquake-etl/pull/151#issuecomment-7572603712).
- **Kỹ năng phù hợp:** Release management, presentation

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
