# EVAL-05 — Tổng kết thực nghiệm và giới hạn đánh giá

**Kết luận:** Đồ án đã đối chiếu bốn phương pháp tìm ứng viên dư chấn hồi cứu
trên hai tập chính thức. Đánh giá được độ phủ cửa sổ, tỷ lệ gán nhiễu, độ ổn
định và thời gian ghi nhận. **Không đủ nhãn độc lập để tính ma trận nhầm lẫn,
Precision, Recall hoặc F1** cho các lượt này. Đây không phải hệ thống dự báo
động đất hay phép xác nhận quan hệ nhân quả.

## 1. Dữ liệu đánh giá

| Tập | Vai trò | Thời kỳ UTC | Tháng | Cửa sổ trận chính | Dòng ứng viên |
|---|---|---|---:|---:|---:|
| REPRODUCTION | Chốt quy tắc và phương pháp đối chiếu | 01/2000–09/2018 | 225 | 194 | 156.710 |
| EXTENSION | Áp dụng quy tắc đã khóa ngoài kỳ, không chỉnh tham số | 10/2018–12/2023 | 63 | 45 | 233.664 |
| Tổng | Hai tập chính thức | 01/2000–12/2023 | 288 | 239 | 390.374 |

Một dòng là cặp (trận chính, ứng viên trong cửa sổ), không phải một động đất
duy nhất hoặc một dư chấn đã xác nhận. “Train/test” ở đây là chốt quy tắc /
đánh giá ngoài kỳ, không phải học có giám sát. [EVAL-01](EVAL-01_DATASET_AND_REFERENCE_LABELS.md)
ghi dataset ID, snapshot, biên UTC và lý do không đưa pilot 279 dòng vào bảng.

## 2. So sánh bốn phương pháp

| Tập | Phương pháp | Cửa sổ thành công / tổng | Nhiễu TB (%) | Jaccard TB | Thời gian ghi nhận (s) |
|---|---|---:|---:|---:|---:|
| REPRODUCTION | WINDOW | 194/194 (100,0%) | 0,00 | 1,0000 | 21,17 |
| REPRODUCTION | DBSCAN | 128/194 (66,0%) | 20,63 | 0,9743 | 73,93 |
| REPRODUCTION | HDBSCAN_GLOBAL | 142/194 (73,2%) | 15,95 | 0,8718 | 93,48 |
| REPRODUCTION | HDBSCAN_ADAPTIVE | 130/194 (67,0%) | 31,11 | 0,9338 | 110,35 |
| EXTENSION | WINDOW | 45/45 (100,0%) | 0,00 | 1,0000 | 55,72 |
| EXTENSION | DBSCAN | 30/45 (66,7%) | 20,27 | 0,9917 | 1.489,11 |
| EXTENSION | HDBSCAN_GLOBAL | 26/45 (57,8%) | 21,21 | 0,8129 | 1.751,23 |
| EXTENSION | HDBSCAN_ADAPTIVE | 30/45 (66,7%) | 26,79 | 0,9542 | 5.136,61 |

Nguồn: [EVAL-02](EVAL-02_OFFICIAL_METHOD_COMPARISON.md) đối chiếu [EXP-04 v2](EXP-04_OFFICIAL_REPRODUCTION.md)
và [EXP-05 v2](EXP-05_EXTENSION_EVALUATION.md). Thành công tính trên toàn bộ
cửa sổ, kể cả thất bại; **không phải accuracy**. Nhiễu là trung bình trên
các cửa sổ có giá trị, không phải tỷ lệ gộp. Jaccard đo độ ổn định giữa
các lần nhiễu nhẹ đầu vào, không đo độ đúng. EVAL-02 ghi mẫu số từng chỉ số
và DBCV nếu tính được. Thời gian gồm fit và các phép đo chất lượng; không so
tốc độ giữa hai tập khác workload và môi trường.

- WINDOW có kết quả ở tất cả cửa sổ, nhưng không lọc nhiễu nền: phù hợp làm
  baseline, không thể gọi là mô hình tốt nhất chỉ vì đạt 100%.
- HDBSCAN Global có độ phủ cao nhất trong ba phương pháp phân cụm ở
  REPRODUCTION (142/194), nhưng giảm khoảng 15,4 điểm phần trăm ở EXTENSION
  (26/45). DBSCAN và HDBSCAN Adaptive cùng đạt 30/45 ngoài kỳ; DBSCAN có Jaccard
  cao hơn trong lượt này (0,9917 so với 0,9542). Đây là các đánh đổi, không
  phải bằng chứng một phương pháp phân loại dư chấn đúng hơn.

![Tỷ lệ cửa sổ thành công theo bốn phương pháp và hai thời kỳ](images/eval-04/success-by-period.svg)

## 3. Đối chiếu bài báo và hình minh họa

Đối chiếu [Chu & Beroza (2022)](https://doi.org/10.1093/gji/ggac024) ghép được
**65/80 dòng trận chính trong bảng phụ lục** với REPRODUCTION. Con số này
không phải tỷ lệ khớp dư chấn hay kết quả trên tập 64 trận cuối của bài.
Phép tìm chính trong bài dùng M꜀ = 2; REPRODUCTION dùng M꜀ = 0,5 và cửa sổ
khác. Do đó chỉ đối chiếu thiết kế và cách chọn chuỗi, không đặt số đếm
dư chấn cạnh nhau như phép đo định lượng tương đương. Xem [EVAL-03](EVAL-03_PAPER_COMPARISON.md)
để biết quy tắc ghép và ví dụ Miyagi-Oki.

![Ca điển hình: bốn phương pháp trên cùng 58 ứng viên theo dx/dy](images/eval-04/typical-window-spatial.svg)

Dùng hình 2×2 cho slide chính: hai trục cùng đơn vị km, trận chính ở (0, 0).
[Ca khó](images/eval-04/difficult-window-spatial.svg) cho thấy DBSCAN và
HDBSCAN Adaptive có thể gán trận chính là nhiễu; đó là cửa sổ thất bại,
không phải kết luận “không có dư chấn”. [EVAL-04](EVAL-04_OFFICIAL_FIGURES.md)
có góc nhìn thời gian, danh tính lần chạy và cách tạo lại hình; hai góc nhìn
dùng cùng kết quả, không phải hai lần phân cụm.

## 4. Ma trận nhầm lẫn, Precision, Recall và F1

Áp dụng cho **cả hai tập REPRODUCTION và EXTENSION**, không gộp số liệu giữa tập:

| Phương pháp | Ma trận (TP / FP / FN / TN) | Precision | Recall | F1 |
|---|---|---|---|---|
| WINDOW | N/A / N/A / N/A / N/A | N/A | N/A | N/A |
| DBSCAN | N/A / N/A / N/A / N/A | N/A | N/A | N/A |
| HDBSCAN_GLOBAL | N/A / N/A / N/A / N/A | N/A | N/A | N/A |
| HDBSCAN_ADAPTIVE | N/A / N/A / N/A / N/A | N/A | N/A | N/A |

N/A ở đây là **không đánh giá được** do thiếu nhãn tham chiếu ở cấp cặp
(trận chính, sự kiện POST); không phải bằng 0 hay do mẫu số được đo là 0.
Catalog quan sát, số đếm theo trận chính của bài báo, điểm màu trong hình
và nhãn do chính thuật toán sinh ra đều không thay thế được nhãn độc lập.
Không gán cặp vắng trong phụ lục là âm. Nếu có bộ nhãn đủ điều kiện sau này,
cần đánh giá cả bốn phương pháp trên cùng tập cặp, công bố độ phủ và tách
các trường hợp chưa biết hoặc không có dự đoán trước khi tính chỉ số.

## 5. Phép đo mới và phần chưa thực hiện

- **Đã đo ở các lượt trước:** chỉ số EXP-04/05 trên hai tập chính thức.
  Đối chiếu phụ lục và hình EVAL-03/04 cũng đã có evidence riêng.
- **Trong EVAL-05:** tổng hợp và đối soát bảng/hình từ evidence đã lưu,
  không fit lại mô hình, không tạo nhãn mới và không đo runtime mới.
- **Benchmark định dạng lưu trữ:** chưa chạy; đây là mục tùy chọn của
  [EVAL-05](../task/tasks/EVAL-05.md), không phải kết quả ML hoặc điều kiện Done.
  Nếu cần đo sau: dùng cùng dữ liệu, schema, máy và Spark/MinIO cho CSV,
  Parquet và Iceberg dùng Parquet. Ghi cache/codec/partition, chạy ba lượt
  mỗi định dạng, đối soát truy vấn trước khi so trung vị ghi/quét/lọc (s)
  và dung lượng (MiB, ghi rõ tính hay không tính metadata). Không dùng số
  minh họa từ project khác làm số đo của đồ án này.
