# EVAL-01 — Bảng dữ liệu và nhãn tham chiếu

Ngày đối chiếu: **02/12/2026**. Nguồn là evidence đã nghiệm thu trong repo, không
phải một lần export hoặc chạy mô hình mới.

## Hai tập dữ liệu chính thức

| Tập | Vai trò | Khoảng bao phủ UTC | Tháng | Cửa sổ trận chính | Dòng ứng viên (feature rows) | M꜀ toàn tập | Shard |
|---|---|---|---:|---:|---:|---:|---:|
| REPRODUCTION | Tái lập, so sánh và chốt quy tắc (EXP-04) | 01/2000–09/2018 | 225 | 194 | 156.710 | 0,5 | 2 |
| EXTENSION | Đánh giá ngoài kỳ với quy tắc đã khóa, không chỉnh tham số (EXP-05) | 10/2018–12/2023 | 63 | 45 | 233.664 | 0,4 | 4 |
| Tổng | Hai export chính thức, không gồm pilot | 01/2000–12/2023 | 288 | 239 | 390.374 | — | 6 |

Biên UTC chính xác là `[2000-01-01T00:00:00Z, 2018-10-01T00:00:00Z)` và
`[2018-10-01T00:00:00Z, 2024-01-01T00:00:00Z)`. Không có tháng hở hoặc trùng.
Cửa sổ không đủ bao phủ bị loại theo quy tắc của DAT-03 (6 ở REPRODUCTION, 3
ở EXTENSION), không cắt ngắn hoặc dùng dữ liệu xuyên biên. Khoảng bao phủ
không phải độ dài của từng cửa sổ.

| Tập | Dataset ID | Gold event snapshot ID | ML mainshock snapshot ID | ML candidate snapshot ID |
|---|---|---|---|---|
| REPRODUCTION | `ds_907fe748fafdfc0f072ce4db4e1cf0aa619ed18877129e17c8440b43062c3d87` | `7580315846938041321` | `1957783528751700572` | `8630956593891133958` |
| EXTENSION | `ds_5259d2fe13e027245559e1ec4a1e696b5d94d0b67f44d5ec80738c9e984978be` | `7580315846938041321` | `6363869172659179753` | `8847691976382564823` |

Cả hai ở trạng thái `EXPORTED`, dùng cùng Gold publication
`pub_832ce36ac875f546528718c3545442a77a0097f7573379f30ed92f2a43c481f4`.
Hai dataset có ID và tập con thời gian riêng dù ghim cùng snapshot nguồn.
Đối chiếu: [DAT-03 Final Acceptance](DAT-03_FINAL_ACCEPTANCE_20261116.md),
[DAT-03 Official Collections](DAT-03_OFFICIAL_COLLECTIONS_20261115.json),
[EXP-04 JSON](EXP-04_OFFICIAL_REPRODUCTION.json) và
[EXP-05 JSON](EXP-05_EXTENSION_EVALUATION.json).

- **Một dòng** là một cặp `(mainshock_event_id, candidate_event_id)` trong một
  dataset. Một sự kiện có thể xuất hiện ở nhiều cửa sổ. Các count trong bảng
  không phải số động đất duy nhất, số nhãn dương hoặc chỉ số accuracy. Các pha
  PRE/MAINSHOCK/POST là quan hệ thời gian, không phải nhãn dư chấn độc lập.
- **“Train/test”** chỉ là cách nói tắt trong báo cáo. REPRODUCTION dùng để đánh
  giá và khóa quy tắc phân cụm; EXTENSION áp dụng cùng quy tắc cho cửa sổ ở kỳ
  sau. Đây không phải chia ngẫu nhiên mẫu có nhãn hoặc huấn luyện bộ phân loại
  giám sát. M꜀ được audit theo từng tập, nên hai giá trị không hàm ý chỉnh
  tham số mô hình trên EXTENSION.
- [Pilot DAT-02](DAT-02-pilot-inspection.json) có **279 dòng / 2 cửa sổ**,
  `PARTIAL`, chỉ dùng phát triển. Không dùng thay một trong hai export, không
  cộng vào tổng và không dùng để báo cáo chính thức.

## Quy tắc kiểm tra nhãn

Phạm vi đánh giá cần đúng cấp **(trận chính, sự kiện sau trận chính)**. Cần hệ
quy chiếu độc lập với bốn phương pháp của đồ án, ghép được hai đầu cặp và ghi rõ
phạm vi các ứng viên đã được xét.

- **Dương:** nguồn tham chiếu xác nhận chính sự kiện đó là dư chấn của đúng
  trận chính đó.
- **Âm:** nguồn tham chiếu xác nhận ứng viên đó thuộc nền/không liên quan
  trong cùng phạm vi đã đối chiếu, hoặc công bố rõ một quy tắc gán nhãn đầy đủ
  trên tập ứng viên cố định. Không có tên trong danh sách dương không tự động
  là âm. Ngoài phạm vi, chưa ghép, mơ hồ hoặc chưa xét là **không xác định**.
- `POST`, nhãn nhiễu, cluster ID hay các nhãn do Window/DBSCAN/HDBSCAN tạo ra
  không phải đáp án. JMA gốc là catalog quan sát sự kiện; không tự suy ra liên
  kết vật lý từ việc hai sự kiện ở gần nhau.

## Đối chiếu bài báo và tệp phụ lục

[Chu & Beroza (2022), *Aftershock productivity of intermediate-depth earthquakes in Japan*](https://doi.org/10.1093/gji/ggac024)
dùng JMA từ 01/2000 đến 09/2018 và tập trung vào động đất sâu 50–200 km ở
các vùng thuộc hai mảng hút chìm PAC/PHS (mục 2). Đây là **giai đoạn trùng
REPRODUCTION**, không có thời kỳ đánh giá EXTENSION. Cùng nguồn và giai
đoạn không bảo đảm cùng tập trận chính, ngưỡng M꜀ hoặc cửa sổ đếm.
Ví dụ, bài báo dùng M꜀ = 2 cho phép tìm dư chấn chính (mục 3.1.1), còn
REPRODUCTION export dùng M꜀ = 0,5. Số đếm do bài báo tạo bằng các thuật toán
(mục 3.1.2) dùng làm mốc so sánh phương pháp, không phải nhãn chuẩn độc lập.

Kiểm tra ZIP `ggac024_supplemental_files.zip` từ [trang nhà xuất bản](https://academic.oup.com/gji/article-abstract/230/1/448/6517095)
(mục *Data availability* và tệp phụ lục):
SHA-256 `2783c0f9a2f27afec67601e7aa6861b5a4f1eb002462135ee2da5c6dc825a5d1`.
CRC kiểm qua cho cả ZIP ngoài và ZIP dữ liệu lồng bên trong. Không đưa ZIP
hoặc dữ liệu nguồn vào repo.

| Nguồn đã rà | Tìm được | Dùng để làm gì |
|---|---|---|
| `aftershocks_data.zip` → `catalogue.txt` | 395.650 dòng quan sát; cột vị trí, vùng, độ sâu, M JMA, ngày giờ và sai số độ sâu. Không có cột trận chính liên kết hoặc nhãn dương/âm. | Hỗ trợ đối chiếu sự kiện. Catalog này có cả dòng trước năm 2000; không dùng năm của tệp để thay cửa sổ nghiên cứu của bài báo. |
| `aftershock_data.mat` | Struct 29 trường, mỗi trường 80 giá trị; có thời gian, tọa độ, độ lớn, vùng, thông số slab và các cột số đếm `aft_count_1`, `aft_count_nn`, `aft_count_gk`, … Không có danh sách cặp với ID/nhãn từng ứng viên. | Có thể đối chiếu số đếm theo trận chính nếu khớp cohort và cách đếm. 80 dòng trong tệp không phải tuyên bố về cỡ mẫu sau mọi lần lọc của bài báo. |
| `aftershock_data.rds` | Rà tên trường trong dữ liệu R serialized sau giải nén: có trường thời gian/vị trí và các cột đếm tương ứng. Không dùng phép kiểm tên trường này để tuyên bố MAT và RDS trùng từng giá trị. | Không cung cấp bằng chứng xác nhận một bộ nhãn cặp độc lập. |
| `Paper_supplements__aftershocks___Clean_.pdf` | Rà văn bản 25 trang: bảng S1–S5 báo cáo thống kê/tham số; hình S3–S4 minh họa chuỗi được chọn, hình S5–S6 so sánh số đếm. Không thấy bảng khóa sự kiện và nhãn ở cấp cặp. | Dùng minh họa và dẫn phương pháp, không đọc điểm từ hình thành nhãn. |

**Phạm vi ghép được ở EVAL-01:** đã xác nhận giai đoạn và nguồn quan sát
chung. Chưa xác nhận số trận chính trùng từng sự kiện. Tệp thống kê có thời
gian, tọa độ và độ lớn để [EVAL-03 — Đối chiếu kết quả với Chu & Beroza (2022)](../task/tasks/EVAL-03.md)
ghép thử trên REPRODUCTION, sau khi xác minh quy ước múi giờ và đối chiếu
bộ lọc/vùng/M꜀/cửa sổ. Chỉ so số đếm khi ghép được duy nhất và điều kiện
tương thích; nếu không, so định tính và nêu chênh lệch. Số đếm bằng nhau
không cho biết hai phương pháp chọn đúng cùng các sự kiện.

## Kết luận cho EVAL-05

**Không đủ nhãn tham chiếu độc lập**: trong các nguồn đã rà, chưa xác minh được
tập con nào có cả nhãn dương/âm ở cấp cặp và phạm vi ứng viên đủ rõ. Với
[EVAL-05 — Chốt ma trận nhầm lẫn, F1 và phần đo bổ sung](../task/tasks/EVAL-05.md),
ghi **N/A** cho TP/FP/FN/TN, Precision, Recall và F1 của cả bốn phương pháp trên
cả hai tập. N/A không có nghĩa mô hình thất bại hay giá trị bằng 0. Không lấy
một mô hình làm nhãn chuẩn và không biến số đếm theo trận chính thành nhãn.

Không chặn [EVAL-02 — So sánh bốn phương pháp trên hai tập chính thức](../task/tasks/EVAL-02.md)
hay [EVAL-04 — Trực quan hóa cụm và kết quả ngoài kỳ](../task/tasks/EVAL-04.md):
vẫn dùng tỷ lệ cửa sổ thành công, tỷ lệ nhiễu, Jaccard stability và hình phân
cụm. Đây là đánh giá hồi cứu ứng viên dư chấn, không phải dự báo động đất
hay xác nhận quan hệ nhân quả.

## Kiểm tra đối soát

Đã kiểm SHA-256 của bốn JSON nguồn theo DAT-03 Final Acceptance; đối chiếu
`preflights` và `final_readback` giữa build/rerun với dataset identity, snapshot
và counts trong EXP-04/05. Hai khoảng UTC nối đúng tại 01/10/2018, tổng khớp
288 tháng / 239 cửa sổ / 390.374 dòng / 6 shard. Pin rule EXP-04 khớp SHA-256
dạng LF trong EXP-05; gate freeze đạt và không có tuning trên EXTENSION.
Kiểm tra dùng evidence tĩnh; không đọc lại warehouse, chạy ETL hoặc fit mới.
