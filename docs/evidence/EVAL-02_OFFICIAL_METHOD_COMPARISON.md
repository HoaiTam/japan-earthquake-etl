# EVAL-02 — So sánh bốn phương pháp trên hai tập chính thức

Tổng hợp kết quả đã lưu từ [EXP-04 — REPRODUCTION v2](EXP-04_OFFICIAL_REPRODUCTION.md)
và [EXP-05 — EXTENSION v2](EXP-05_EXTENSION_EVALUATION.md). Mỗi tập dùng bốn
phương pháp trên cùng tập cửa sổ của chính nó; không trộn pilot hoặc kết quả
REPRODUCTION Windows cũ (Adaptive 131/194). [EVAL-01](EVAL-01_DATASET_AND_REFERENCE_LABELS.md)
ghi danh tính dữ liệu, snapshot và phạm vi chính xác.

## Kết quả thực nghiệm đã đối soát

| Tập | Phương pháp | Cửa sổ thành công / tổng (%) | Nhiễu TB (%, số cửa sổ có giá trị) | Jaccard TB (số cửa sổ có giá trị) | DBCV TB (số cửa sổ có giá trị) | Thời gian ghi nhận (s) |
|---|---|---:|---:|---:|---:|---:|
| REPRODUCTION | WINDOW | 194/194 (100,0%) | 0,00 (194/194) | 1,0000 (194/194) | N/A (0/194) | 21,17 |
| REPRODUCTION | DBSCAN | 128/194 (66,0%) | 20,63 (128/194) | 0,9743 (194/194) | 0,0912 (98/194) | 73,93 |
| REPRODUCTION | HDBSCAN_GLOBAL | 142/194 (73,2%) | 15,95 (142/194) | 0,8718 (194/194) | 0,3195 (101/194) | 93,48 |
| REPRODUCTION | HDBSCAN_ADAPTIVE | 130/194 (67,0%) | 31,11 (130/194) | 0,9338 (194/194) | 0,3112 (32/194) | 110,35 |
| EXTENSION | WINDOW | 45/45 (100,0%) | 0,00 (45/45) | 1,0000 (45/45) | N/A (0/45) | 55,72 |
| EXTENSION | DBSCAN | 30/45 (66,7%) | 20,27 (30/45) | 0,9917 (45/45) | 0,0026 (27/45) | 1.489,11 |
| EXTENSION | HDBSCAN_GLOBAL | 26/45 (57,8%) | 21,21 (26/45) | 0,8129 (45/45) | 0,2580 (25/45) | 1.751,23 |
| EXTENSION | HDBSCAN_ADAPTIVE | 30/45 (66,7%) | 26,79 (30/45) | 0,9542 (45/45) | 0,0800 (11/45) | 5.136,61 |

- **Thành công:** trạng thái `SUCCESS` của cửa sổ, chia cho **toàn bộ** cửa sổ
  của tập (kể cả thất bại). Trong các kết quả này, tất cả cửa sổ thất bại là
  do trận chính bị xếp nhiễu. Thành công không có nghĩa nhận diện đúng dư chấn.
- **Nhiễu TB:** trung bình không trọng số của tỷ lệ điểm bị thuật toán gán
  nhiễu trong từng cửa sổ có giá trị. Trong hai lượt này, các cửa sổ thất bại
  có `noise_ratio = null`; vì vậy mẫu số của nhiễu không luôn là toàn bộ cửa sổ.
  Đây không phải tỷ lệ gộp trên tất cả dòng. WINDOW không phân loại nhiễu
  nên báo 0%, không có nghĩa dữ liệu không nhiễu.
- **Jaccard TB:** so tập thành viên chuỗi giữa các cặp lần chạy có nhiễu
  Gaussian trên feature đã scale (5 lần lặp, sigma 0,01, seed 42), rồi lấy
  trung bình theo cửa sổ có giá trị. Hai tập thành viên rỗng cũng có thể
  cho Jaccard 1; đây là độ ổn định, không phải đối chiếu nhãn.
- **DBCV** đánh giá cấu trúc cụm theo mật độ trên những cửa sổ tính được.
  WINDOW không áp dụng. Không thay N/A bằng 0, không xếp hạng hai DBCV trung
  bình mà bỏ qua việc chúng có thể dựa trên các tập con cửa sổ khác nhau.
- **Thời gian:** lấy từ bảng kết quả chính thức, gồm fit và các phép đo
  DBCV/Omori/stability. Đây không phải thời gian fit riêng, thời gian ETL hay
  benchmark lặp trên cùng máy.

## Đánh đổi khi chọn phương pháp

- **WINDOW** trả kết quả cho mọi cửa sổ và có thời gian thấp nhất **trong
  từng lượt ghi nhận**, nhưng không lọc nhiễu nền. Dùng làm baseline, không
  kết luận thắng chỉ vì 100% thành công và Jaccard 1,0000.
- **REPRODUCTION:** trong ba phương pháp phân cụm, HDBSCAN Global có độ phủ
  cửa sổ cao nhất (142/194), nhưng Jaccard thấp hơn DBSCAN (0,8718 so với
  0,9743) và thời gian ghi nhận cao hơn (93,48 s so với 73,93 s).
- **EXTENSION:** DBSCAN và HDBSCAN Adaptive cùng đạt 30/45. DBSCAN ổn định
  hơn theo Jaccard (0,9917 so với 0,9542) và có thời gian ghi nhận thấp hơn
  trong lượt này; Adaptive có tỷ lệ nhiễu trung bình cao hơn (26,79% so với
  20,27%) trên tập cửa sổ có giá trị của riêng nó. Hai tập con không nhất
  thiết giống nhau; tỷ lệ cao hơn không chứng minh phân loại nền đúng hơn.
- **Theo thời kỳ:** HDBSCAN Global giảm từ 73,2% xuống 57,8% cửa sổ thành
  công, khoảng 15,4 điểm phần trăm. Đây là chênh lệch mô tả giữa hai cohort,
  không chứng minh nguyên nhân. EXTENSION ít cửa sổ hơn nhưng có 233.664
  dòng ứng viên so với 156.710 và trung bình khoảng 6,43 lần ứng viên/cửa
  sổ. Khác workload, M꜀ và môi trường chạy nên không dùng runtime hai tập
  để tuyên bố tăng tốc hoặc chậm đi do thuật toán.

## Nguồn và kiểm tra

- Dùng `evaluation_summary` trong [EXP-04 JSON](EXP-04_OFFICIAL_REPRODUCTION.json)
  và `extension_evaluation_summary` trong [EXP-05 JSON](EXP-05_EXTENSION_EVALUATION.json).
  Số thành công, tỷ lệ nhiễu, Jaccard, DBCV và mẫu số lấy từ
  `algorithm_details` (đếm mẫu số nhiễu từ `window_evaluations`); runtime dùng
  giá trị hiển thị hai chữ số của `comparison_table`. Tỷ lệ thành công tính trực tiếp từ số nguyên rồi làm
  tròn một chữ số.
- Đối soát cùng Gold snapshot và cùng mã băm cấu hình chuẩn hóa cho cả
  bốn phương pháp; hai tập vẫn có dataset ID riêng. EXP-05 ghi nhận freeze
  gate đạt, không chỉnh tham số, dùng lại metrics đã pin của lượt EXTENSION
  trước đó; không diễn giải thành một lần fit mới trên môi trường của EXP-04.
- Đã kiểm 8/8 dòng với các record theo cửa sổ: trùng bộ ID trận chính và
  số ứng viên theo cửa sổ giữa bốn phương pháp trong mỗi tập; khớp counts,
  mẫu số và cách tính các trung bình.
- EVAL-02 chỉ đọc evidence, không fit lại. Theo [EVAL-01](EVAL-01_DATASET_AND_REFERENCE_LABELS.md),
  không dùng accuracy, Precision, Recall hay F1 vì thiếu nhãn tham chiếu
  độc lập. So sánh trực tiếp với bài báo thuộc
  [EVAL-03 — Đối chiếu kết quả với Chu & Beroza (2022)](../task/tasks/EVAL-03.md);
  hình cụm và biểu đồ từ bảng này thuộc
  [EVAL-04 — Trực quan hóa cụm và kết quả ngoài kỳ](../task/tasks/EVAL-04.md).
