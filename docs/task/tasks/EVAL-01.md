---
task_id: "EVAL-01"
status: "Backlog"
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

- [ ] Bảng ghi dataset ID, snapshot, thời gian, số tháng/cửa sổ/dòng ứng viên: REPRODUCTION 01/2000–09/2018 (225/194/156.710); EXTENSION 10/2018–12/2023 (63/45/233.664). Pilot 279 dòng không nằm trong hai tập.
- [ ] Giải thích ‘train’ là tập chốt quy tắc, ‘test’ là tập đánh giá ngoài kỳ không tinh chỉnh. Dòng ứng viên không phải số trận động đất duy nhất.
- [ ] Ghi nguồn đã kiểm tra, phạm vi khớp được, cách nhận biết nhãn dương/âm và quyết định cho EVAL-05: đủ nhãn, chỉ đủ trên tập con, hoặc không đủ. Thiếu nhãn không chặn ngày 2–4.

## Theo dõi

- **Trạng thái:** Backlog
- **Assignee:** HoaiTam
- **Reviewer:** unassigned
- **Evidence / PR:** Chưa thực hiện.
