---
task_id: "EVAL-01"
status: "Done"
week: 11
block: "H - Experiment"
workstream: "Dataset & labels"
scope: "Core"
priority: "P1"
effort_hours: 2
assignee: "HoaiTam"
reviewer: "unassigned"
dependencies: ["DAT-03","EXP-05"]
---

# EVAL-01 - Chốt bảng dữ liệu và kiểm tra nhãn tham chiếu

Ngày 1 của kế hoạch tuần cuối. Lập bảng từ [nghiệm thu DAT-03](../../evidence/DAT-03_FINAL_ACCEPTANCE_20261116.md) và hai báo cáo EXP-04/05. Tìm trong [bài báo nền và phụ lục](https://doi.org/10.1093/gji/ggac024) nguồn nhãn độc lập ở cấp cặp (trận chính, sự kiện sau trận chính). Không lấy nhãn cụm của thuật toán làm đáp án.

## Hard dependency

[DAT-03](./DAT-03.md), [EXP-05](./EXP-05.md).

## Đầu ra và tiêu chí Done

- [x] Bảng ghi dataset ID, snapshot, thời gian, số tháng/cửa sổ/dòng ứng viên: REPRODUCTION 01/2000–09/2018 (225/194/156.710); EXTENSION 10/2018–12/2023 (63/45/233.664). Pilot 279 dòng không nằm trong hai tập.
- [x] Giải thích ‘train’ là tập chốt quy tắc, ‘test’ là tập đánh giá ngoài kỳ không tinh chỉnh. Dòng ứng viên không phải số trận động đất duy nhất.
- [x] Rà bài báo và phụ lục thực tế, ghi phạm vi đối chiếu và cách xác định nhãn dương/âm. Kết luận: **không đủ nhãn độc lập ở cấp cặp**; [EVAL-05 — Chốt ma trận nhầm lẫn, F1 và phần đo bổ sung](./EVAL-05.md) báo N/A, không chặn ngày 2–4.

## Theo dõi

- **Trạng thái:** Done
- **Assignee:** HoaiTam
- **Reviewer:** unassigned
- **Evidence / PR:** [Bảng dữ liệu và kiểm tra nhãn tham chiếu, 02/12/2026](../../evidence/EVAL-01_DATASET_AND_REFERENCE_LABELS.md). Chưa có PR hoặc reviewer độc lập.
