# EVAL-04 — Trực quan hóa cụm và kết quả ngoài kỳ

Các hình được tạo từ artifact chính thức đã lưu, **không fit lại mô hình**.
Có hai góc nhìn cho cùng hai cửa sổ REPRODUCTION; biểu đồ thời kỳ dùng số
đếm của [EVAL-02](EVAL-02_OFFICIAL_METHOD_COMPARISON.md).

## Hai cửa sổ REPRODUCTION

**Quy tắc chọn** (dùng trạng thái và số ứng viên trong EXP-04, không dùng
chỉ số chất lượng hoặc hình đã vẽ): trung vị toàn bộ 194 cửa sổ là **58**
ứng viên. Ca điển hình chọn cửa sổ gần trung vị nhất trong các cửa sổ có
đủ bốn kết quả SUCCESS. Ca khó chọn cửa sổ gần trung vị nhất trong các cửa
sổ mà ít nhất một trong ba thuật toán phân cụm thành công và ít nhất một
thất bại; không chỉ định thuật toán nào phải thất bại. Nếu bằng nhau, chọn
ID trận chính nhỏ hơn theo thứ tự từ điển. Hai ví dụ đều có 58 ứng viên,
không đại diện cho phân phối thành công của cả tập.

| Cửa sổ (ID trận chính) | Window | DBSCAN | HDBSCAN Global | HDBSCAN Adaptive |
|---|---:|---|---:|---|
| Điển hình — `evt_f16a9668a53933669856d7b3599e3a18` | 52 POST | 14 POST | 11 POST | 34 POST |
| Khó — `evt_af2e0859ff6cbf7d2e008b875a2d0850` | 57 POST | Thất bại | 54 POST | Thất bại |

### Góc nhìn theo tọa độ — dùng trên slide chính

![Điển hình: bốn phương pháp trên cùng 58 điểm theo dx và dy, trận chính ở gốc](images/eval-04/typical-window-spatial.svg)

**Nếu chỉ có một slide:** dùng hình điển hình 2×2 để đối chiếu trực tiếp
bốn phương pháp trên cùng dữ liệu. Đưa [ca khó theo tọa độ](images/eval-04/difficult-window-spatial.svg)
vào slide bổ sung nếu muốn giải thích trường hợp trận chính bị gán nhiễu.

Trục X là `dx_km` (âm về Tây, dương về Đông), trục Y là `dy_km` (âm về Nam,
dương về Bắc). Hai trục cùng tỷ lệ km, có giới hạn đối xứng và dùng chung
cho bốn ô của mỗi cửa sổ. Trận chính ở **(0, 0)**, giao hai đường đứt nét.
Không bỏ điểm âm hoặc điểm trước trận chính.

### Góc nhìn theo thời gian — phụ lục nếu cần

[Điển hình theo thời gian](images/eval-04/typical-window.svg) ·
[Ca khó theo thời gian](images/eval-04/difficult-window.svg)

Trục X là `delta_time_hours / 24` (ngày, âm là trước trận chính), trục Y
là `hypot(dx_km, dy_km)` (khoảng cách ngang, luôn không âm). Dùng góc nhìn
này khi cần trả lời **sự kiện xuất hiện lúc nào**; không phải phần bắt buộc
trước hay sau hình tọa độ.

Mỗi ô vẽ **toàn bộ cùng tập ứng viên**, không lấy mẫu. Bốn ô trong một hình
dùng cùng thang; hai cửa sổ khác nhau có thang khác. Đây là hai hình chiếu
của **cùng kết quả**, không phải hai lần phân cụm theo vị trí rồi theo thời
gian. Hình chiếu không biểu diễn hết feature 4-D dùng để fit; các điểm có
thể trùng vị trí khi chiếu. Hình thoi luôn chỉ trận chính, kể cả khi thuật toán gán
nhiễu cho nó. Chấm đặc chỉ dòng `POST` thuộc chuỗi, dấu × chỉ `is_noise`,
vòng tròn rỗng là các điểm còn lại (có thể gồm PRE hoặc điểm ngoài chuỗi).
Ô thất bại vẫn hiện điểm và lý do `EXP_MAINSHOCK_CLASSIFIED_AS_NOISE`;
`aftershock_count` của summary là null, không báo “0 dư chấn thật”.

## So sánh hai thời kỳ

![Cửa sổ SUCCESS theo từng phương pháp trên REPRODUCTION và EXTENSION](images/eval-04/success-by-period.svg)

Mẫu số là toàn bộ 194 và 45 cửa sổ, gồm cả cửa sổ thất bại. HDBSCAN Global
giảm từ 142/194 xuống 26/45; DBSCAN và Adaptive cùng đạt 30/45 ngoài kỳ.
Các tỷ lệ này mô tả trạng thái xử lý cửa sổ, **không phải accuracy**; Window
không lọc nhiễu nền. [EVAL-05 — Chốt ma trận nhầm lẫn, F1 và phần đo bổ sung](../task/tasks/EVAL-05.md)
giữ N/A cho các chỉ số cần nhãn độc lập theo [EVAL-01](EVAL-01_DATASET_AND_REFERENCE_LABELS.md).

## Danh tính dữ liệu và lần chạy

- REPRODUCTION: `ds_907fe748fafdfc0f072ce4db4e1cf0aa619ed18877129e17c8440b43062c3d87`;
  dùng cả hai shard của DAT-03 kit v4 và [EXP-04 v2](EXP-04_OFFICIAL_REPRODUCTION.json).
- EXTENSION: `ds_5259d2fe13e027245559e1ec4a1e696b5d94d0b67f44d5ec80738c9e984978be`;
  biểu đồ dùng [EXP-05 v2](EXP-05_EXTENSION_EVALUATION.json), không đọc điểm
  EXTENSION để thay cho hai hình REPRODUCTION.
- Cả hai dùng Gold snapshot `7580315846938041321`.

| Phương pháp | REPRODUCTION full run ID | EXTENSION full run ID (nguồn tổng hợp) |
|---|---|---|
| Window | `exp_run_a8f1350d85fdc6e4bef9b1b22f6fdadc` | `exp_run_6935e84a7a2d3cd85e0123c0086ce522` |
| DBSCAN | `exp_run_f37b9d92eb4c7fe3af9831a600c71cec` | `exp_run_466813fef2f2296f60f7021a7b11e128` |
| HDBSCAN Global | `exp_run_c03a555d83525b8d7d7c9e510fab0d25` | `exp_run_ba9e6bcfc1264176586077993dbd874b` |
| HDBSCAN Adaptive | `exp_run_ade47fe60932cbcd046100b023a89e3c` | `exp_run_3ba14e9eb1cbb50b3cce83ac66321db1` |

## Tạo lại hình

Dùng Python 3.11+ và PyArrow (đã kiểm trên PyArrow 21.0.0). Từ gốc repo,
đặt `EVAL04_TEAM_ZIP` trỏ tới ZIP v4 ghim trong
[DAT-03 Final Acceptance](DAT-03_FINAL_ACCEPTANCE_20261116.json). Đặt
`EVAL04_RESULTS_ROOT` trỏ tới thư mục chứa các full-split bundle đã ghim,
với layout `baselines/{window,dbscan,hdbscan_global}/` và
`adaptive/hdbscan_adaptive/`; mỗi thư mục cần `_SUCCESS.json`,
`memberships.parquet` và `sequence_summary.parquet`. Không dùng bundle
có run ID khác, shard riêng lẻ, hoặc artifact pilot.

```bash
python3 -B scripts/plot-eval04.py \
  --team-zip "$EVAL04_TEAM_ZIP" \
  --results-root "$EVAL04_RESULTS_ROOT" \
  --output-dir docs/evidence/images/eval-04
```

[Script](../../scripts/plot-eval04.py) kiểm SHA ZIP và handoff, pin
`_SUCCESS.json` từ EXP-04, checksum hai Parquet mỗi run và set ID ứng viên
của mỗi ô. Script đối soát count POST, trạng thái và lý do thất bại với
EXP-04; kiểm freeze pin trước khi vẽ biểu đồ. Lệnh tạo năm SVG: hai hình
tọa độ, hai hình thời gian và biểu đồ thời kỳ. Không ghi vào nguồn, không
commit ZIP hoặc Parquet. Nếu không còn các bundle đúng pin, không tái tạo
nhãn từ biểu đồ tổng hợp.
