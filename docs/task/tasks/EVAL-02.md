---
task_id: "EVAL-02"
status: "Done"
week: 11
block: "H - Experiment"
workstream: "Model comparison"
scope: "Core"
priority: "P1"
effort_hours: 3
assignee: "HoaiTam"
reviewer: "unassigned"
dependencies: ["EVAL-01","EXP-04","EXP-05"]
---

# EVAL-02 - So sánh bốn phương pháp trên hai tập chính thức

Ngày 2 của kế hoạch tuần cuối. Dùng [EXP-04](../../evidence/EXP-04_OFFICIAL_REPRODUCTION.md) và [EXP-05](../../evidence/EXP-05_EXTENSION_EVALUATION.md), không fit lại để lập bảng.

## Hard dependency

[EVAL-01](./EVAL-01.md), [EXP-04](./EXP-04.md), [EXP-05](./EXP-05.md).

## Đầu ra và tiêu chí Done

- [x] Bảng có đủ 8 dòng (Window, DBSCAN, HDBSCAN Global, Adaptive × hai tập); mỗi dòng có thành công/tổng cửa sổ, tỷ lệ nhiễu, Jaccard stability và thời gian chạy (giây). Dẫn nguồn từng tập, ghi mẫu số, giữ N/A khi không áp dụng.
- [x] Giải thích đánh đổi giữa độ phủ, độ ổn định và thời gian. Không gọi tỷ lệ thành công là accuracy; không suy ra tăng tốc từ hai lần đo khác môi trường hoặc khác workload.

## Theo dõi

- **Trạng thái:** Done
- **Assignee:** HoaiTam
- **Reviewer:** unassigned
- **Evidence / PR:** [Bảng so sánh chính thức và đối soát 8 dòng](../../evidence/EVAL-02_OFFICIAL_METHOD_COMPARISON.md). Không fit lại; reviewer độc lập chưa được chỉ định.
