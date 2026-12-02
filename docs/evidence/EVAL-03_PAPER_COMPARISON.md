# EVAL-03 — Đối chiếu đồ án với Chu & Beroza (2022)

**Kết luận:** Ghép được **65/80 dòng trận chính trong bảng phụ lục** với
REPRODUCTION. Chưa xác nhận cặp nào đủ điều kiện để so trực tiếp **số dư chấn**
của bài báo với kết quả chính thức của nhóm: khớp trận chính chưa đồng nghĩa
khớp dữ liệu ứng viên, cửa sổ và quy tắc đếm.

## Bài báo, đồ án và ảnh hưởng đến so sánh

Bài tham chiếu: [Chu & Beroza, *Aftershock productivity of intermediate-depth earthquakes in Japan*, GJI 230(1), 448–463](https://doi.org/10.1093/gji/ggac024).
Mốc đồ án: [EXP-04 v2](EXP-04_OFFICIAL_REPRODUCTION.md), [bảng EVAL-02](EVAL-02_OFFICIAL_METHOD_COMPARISON.md)
và [dataset EVAL-01](EVAL-01_DATASET_AND_REFERENCE_LABELS.md).

| Tiêu chí | Bài báo | Đồ án — REPRODUCTION | Ảnh hưởng đến so sánh |
|---|---|---|---|
| Nguồn và thời kỳ | JMA hypocenter, 01/2000–09/2018 (mục 2). | Gold đã ghim snapshot, primary JMA `UNIFIED`, giai đoạn 01/2000–09/2018 theo biên UTC nửa mở. | Cùng nguồn gốc và giai đoạn theo tháng, không đồng nghĩa hai bản catalog hoặc quy tắc ở biên có cùng hàng. |
| Vùng | Hai hệ mảng hút chìm Pacific (PAC) và Philippine Sea (PHS), chia A–I (mục 2, Hình 1). | Vùng Nhật Bản theo [khung tọa độ của đồ án](../specs/SOURCE_COVERAGE.md): 20–50°N, 120–155°E. | Khung địa lý của đồ án không thay thế các vùng và tiêu chí nhận dạng trong mảng của bài báo. |
| Độ sâu, độ lớn và tập trận chính | 50–200 km và M JMA > 5,5; mục 3.2.1 giữ 64/88 sau khi loại thêm các ca chồng chuỗi, khó tách sau Tohoku, ca foreshock Ibaraki-Oki và các sự kiện nghi thuộc mặt tiếp xúc mảng. | 50–200 km (hai biên được giữ) và M > 5,5, động đất tự nhiên đủ điều kiện. 200 đủ điều kiện ban đầu, 6 cửa sổ bị loại vì vượt biên của tập, còn 194. | Hai ngưỡng ban đầu giống nhau nhưng điều kiện lọc sau đó khác. Không coi 194 cửa sổ là 64 trận của bài hoặc coi 80 dòng MAT là danh sách cuối của 64 trận. |
| Ngưỡng đầy đủ M꜀ | M꜀ = 2 cho phép tìm dư chấn chính; kiểm tra độ nhạy tại 0 và dùng 2,5 cho phân tích suy giảm (mục 3.1.1, Hình S7). | M꜀ = 0,5 theo audit trên REPRODUCTION; lọc ứng viên M ≥ M꜀ trước khi phân cụm. | Tập ứng viên chính thức khác ngưỡng của bài. Lọc đầu ra cũ về M ≥ 2 không tương đương phân cụm lại từ tập đầu vào đã lọc. |
| Cửa sổ | Với HDBSCAN, tìm trong đoạn không-thời gian có kích thước gấp đôi cửa sổ lớn hơn theo Gardner–Knopoff hoặc Uhrhammer; bài còn so các phương pháp đếm riêng (mục 3.1.2, Text S2). | `wm_expanded_v1.0` tính bán kính và thời gian theo độ lớn; manifest chính thức có trần 250 km, PRE 720 giờ, POST 17.520 giờ. Loại cửa sổ vượt biên tập, không cắt ngắn. Xem [đặc tả cửa sổ](../specs/MAINSHOCK_AND_CANDIDATE_WINDOWS.md). | Cùng dùng lân cận trận chính nhưng không xác nhận cùng bao không-thời gian hoặc cùng ứng viên. |
| Cách đếm POST | Ví dụ HDBSCAN: chuỗi được xác định theo cụm chứa trận chính, xác suất thành viên dùng để mô tả bất định; số đếm thay đổi theo phương pháp (mục 3.1.2, Hình S3–S6). | Đếm theo cửa sổ: `is_sequence_member = true AND event_role_candidate = 'POST'`; không đếm self, giữ quy tắc POST cho non-self cùng timestamp. Đếm unique đã phân giải chồng cửa sổ của Adaptive là chỉ số khác. Xem [từ điển báo cáo](../specs/ML_REPORT_DATA_DICTIONARY.md). | Không dùng count ứng viên, count đã khử trùng hoặc tỷ lệ cửa sổ SUCCESS thay số đếm của bài. Cả hai bên đều suy luận hồi cứu, không có nhãn đúng/sai độc lập ở cấp cặp. |

EXTENSION (10/2018–12/2023) là kiểm tra ngoài kỳ riêng của đồ án với quy tắc
đã khóa; không dùng để đối chiếu số dư chấn của bài báo.

## Kiểm tra giao nhau theo trận chính

- **Đầu vào đã xác minh:** ZIP phụ lục `ggac024_supplemental_files.zip` từ
  [trang nhà xuất bản](https://academic.oup.com/gji/article-abstract/230/1/448/6517095)
  khớp SHA-256 đã ghi ở EVAL-01. Đọc 80 dòng MAT từ
  `aftershocks_data.zip/aftershocks_data/aftershock_data.mat`. Phía đồ án đọc
  `mainshocks.parquet` ở hai shard REPRODUCTION từ kit v4, đối soát SHA ZIP và
  handoff theo [nghiệm thu DAT-03](DAT-03_FINAL_ACCEPTANCE_20261116.json).
  Dataset ID, Gold snapshot và 194 cặp (ID trận chính, số ứng viên) khớp cả
  bốn phương pháp của [EXP-04 JSON](EXP-04_OFFICIAL_REPRODUCTION.json).
- **Quy tắc ghép:** `time` trong MAT không kèm múi giờ.
  [Định dạng JMA](https://www.data.jma.go.jp/eqev/data/bulletin/data/format/hypfmt_e.html)
  dùng JST (UTC+9), nên kiểm giả thuyết JST rồi đổi về UTC; thử đọc nguyên
  giờ dưới dạng UTC làm đối chứng. Lấy các dòng nằm trong period của manifest.
  Một ứng viên ghép phải đồng thời lệch thời gian ≤ 2 giây, khoảng cách ngang
  Haversine ≤ 10 km, độ sâu ≤ 5 km và chênh độ lớn ≤ 0,1. Chỉ nhận nếu mỗi
  đầu có đúng một ứng viên theo cả hai chiều. Đọc timestamp INT96 của đồ án
  theo profile Spark UTC ở độ chính xác microsecond.
- **Kết quả:** JST → UTC cho **65 cặp 1–1, 15 dòng không ghép, 0 mơ hồ** trên
  80 dòng trong period; đọc MAT như UTC cho **0 cặp**. Trong 65 cặp, sai lệch
  thời gian lớn nhất **0,98 giây**; vĩ/kinh độ, độ sâu và độ lớn trùng tới
  độ chính xác của dữ liệu đọc. Đây là bằng chứng ủng hộ cách diễn giải
  JST cho tệp MAT, không phải xác minh tư cách thuộc tập 64 trận của bài.

**Ví dụ:** Hình S3 (trang 18 của PDF phụ lục) minh họa Miyagi-Oki M7,1.
Dòng MAT `26-May-2003 18:24:33` ghép duy nhất với trận
`2003-05-26T09:24:33.420Z` trong REPRODUCTION. Hai phía khớp trận chính, nhưng
Hình S3 dùng M꜀ = 2, còn lượt EXP-04 v2 dùng M꜀ = 0,5 và cửa sổ riêng của
đồ án. Vì vậy chỉ đối chiếu cách chọn chuỗi, **không đưa hai số đếm vào một
phép đo chênh lệch**.

## Cách trình bày kết quả

Bài báo báo cáo **31/64 trận có ít nhất một dư chấn theo ngưỡng của họ**
(mục 3.2.1, Hình 2). Đây là tỷ lệ trận có dư chấn trong một mẫu đã lọc,
không phải tỷ lệ cửa sổ `SUCCESS` của EVAL-02. Không chia hai tỷ lệ để nói
đồ án tốt hơn, không suy ra F1 từ tổng. Nếu cần so đếm định lượng sau này,
phải xác nhận danh sách trận và mẫu ứng viên trùng, thống nhất M꜀, cửa sổ và
quy tắc đếm, sau đó chạy một lượt đối chiếu có pin riêng; phép đo đó chưa có
task phụ trách. EVAL-03 chỉ đọc artifact đã nghiệm thu, không chạy lại pipeline,
truy vấn warehouse hay fit mô hình.

[EVAL-04 — Trực quan hóa cụm và kết quả ngoài kỳ](../task/tasks/EVAL-04.md)
có thể dùng mẫu minh họa của đồ án, nhưng không lấy màu/điểm trong hình bài
báo làm nhãn. [EVAL-05 — Chốt ma trận nhầm lẫn, F1 và phần đo bổ sung](../task/tasks/EVAL-05.md)
vẫn báo N/A cho chỉ số cần nhãn độc lập.
