---
task_id: "EVAL-05"
status: "Done"
week: 11
block: "H - Experiment"
workstream: "Final measurements"
scope: "Core"
priority: "P1"
effort_hours: 4
assignee: "HoaiTam"
reviewer: "unassigned"
dependencies: ["EVAL-01","EVAL-02","EVAL-03","EVAL-04"]
---

# EVAL-05 - Chốt ma trận nhầm lẫn, F1 và phần đo bổ sung

Ngày 5 của kế hoạch tuần cuối. Dùng quyết định về nhãn của EVAL-01. Hoàn tất một trong hai nhánh dưới đây và tập hợp bảng, hình, nguồn cùng giới hạn vào báo cáo cuối.

## Hard dependency

[EVAL-01](./EVAL-01.md), [EVAL-02](./EVAL-02.md), [EVAL-03](./EVAL-03.md), [EVAL-04](./EVAL-04.md).

## Đầu ra và tiêu chí Done

- [ ] Đủ nhãn độc lập: xét cùng tập cặp (mainshock, sự kiện POST) cho cả bốn phương pháp. Ghi quy tắc xác định dương/âm, coverage, số cặp chưa rõ hoặc không có dự đoán. Với mỗi phương pháp xuất ma trận TP/FP/FN/TN, Precision, Recall, F1 và số cặp; ghi N/A khi mẫu số bằng 0. Nếu chỉ có tập con, không suy rộng.
- [x] Không đủ nhãn (nhánh áp dụng): ghi N/A cho ma trận và các chỉ số trên, dẫn kết quả rà nguồn. Không mặc định cặp không có trong bài là âm. Dùng kết quả phân cụm EVAL-02/04 để trả lời thay thế.
- [ ] Nếu thầy cần thêm phép đo Big Data và còn thời gian: dùng cùng tập dữ liệu, schema và máy, Spark/MinIO để so CSV, Parquet và Iceberg dùng Parquet. Ghi cache, codec, partition, 3 lượt/định dạng, trung vị ghi/quét/lọc (s) và dung lượng (MiB, nói rõ metadata); đối soát kết quả truy vấn. Tách riêng khỏi bảng ML. Đây là nhánh tùy chọn, không phải điều kiện Done.
- [x] Bàn giao [báo cáo cuối](../../evidence/EVAL-05_FINAL_EVALUATION.md) với bảng dữ liệu, so mô hình, đối chiếu bài báo, hình cụm và kết luận về nhãn. Tách rõ kết quả EXP đã đo và phần chưa thực hiện.

Nhánh đủ nhãn không áp dụng theo EVAL-01. Benchmark định dạng lưu trữ vẫn
chưa chạy; đây là phần tùy chọn của EVAL-05, không chặn Done.

## Theo dõi

- **Trạng thái:** Done
- **Assignee:** HoaiTam
- **Reviewer:** unassigned
- **Evidence / PR:** [Tổng kết thực nghiệm và giới hạn đánh giá](../../evidence/EVAL-05_FINAL_EVALUATION.md). Đối soát 8 dòng, mẫu số, biểu đồ và pin với evidence gốc; không fit lại. Reviewer độc lập chưa được chỉ định.
