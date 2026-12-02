---
task_id: "EVAL-04"
status: "Done"
week: 11
block: "H - Experiment"
workstream: "Experiment figures"
scope: "Core"
priority: "P1"
effort_hours: 3
assignee: "HoaiTam"
reviewer: "unassigned"
dependencies: ["EVAL-02"]
---

# EVAL-04 - Trực quan hóa cụm và kết quả ngoài kỳ

Ngày 4 của kế hoạch tuần cuối. Đọc membership và summary đã lưu của experiment chính thức. Chọn trước một cửa sổ đại diện và một cửa sổ khó theo tiêu chí ghi được (ví dụ số ứng viên gần trung vị và cửa sổ có trận chính bị gán nhiễu); không chọn theo thuật toán muốn làm nổi bật.

## Hard dependency

[EVAL-02](./EVAL-02.md).

## Đầu ra và tiêu chí Done

- [x] Hai hình, mỗi hình gồm bốn ô trên cùng 58 ứng viên, trục, đơn vị và chú giải. Ca khó giữ ô DBSCAN và Adaptive thất bại, kèm nguyên nhân.
- [x] Biểu đồ thành công giữa hai tập khớp EVAL-02. Báo cáo có dataset/run ID, ID cửa sổ và lệnh tạo lại từ artifact chính thức đã lưu. Không dùng pilot hoặc loss curve.
- [x] Bản trình chiếu: hình 2×2 theo tọa độ có cả dấu âm/dương, cùng tỷ lệ km theo hai trục và trận chính tại (0, 0). Giữ hình thời gian ở phụ lục với cùng điểm và nhãn.

## Theo dõi

- **Trạng thái:** Done
- **Assignee:** HoaiTam
- **Reviewer:** unassigned
- **Evidence / PR:** [Bản trình chiếu, hình bổ sung và lệnh tái tạo](../../evidence/EVAL-04_OFFICIAL_FIGURES.md). Reviewer độc lập chưa được chỉ định.
