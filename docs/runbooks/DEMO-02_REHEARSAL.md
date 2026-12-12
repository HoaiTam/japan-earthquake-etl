# DEMO-02 — Rehearsal và release candidate

[DEMO-02](../task/tasks/DEMO-02.md) đang chuẩn bị buổi chạy thử. Dùng gói,
manifest và preflight của [DEMO-01](./DEMO-01_DEMO_PACKAGE.md). Tiêu chí bàn
giao Core theo [MVP Definition of Done](../specs/MVP_SCOPE_KPI_AND_DOD.md).

## Chạy trước trên máy trình bày

Tách rõ hai chế độ chuẩn bị theo kết quả `overall_status` của preflight; **không**
trộn report pilot `DEVELOPMENT_ONLY` với buổi diễn tập official. Mỗi lần chuẩn bị
hoặc diễn tập phải tạo **một thư mục con mới chưa tồn tại** dưới `staging/demo-02/`
(gắn với mốc phiên UTC hiện tại) và **tách riêng bước chạy preflight khỏi bước
render/mở báo cáo**: chỉ dùng JSON vừa sinh của lần chạy hiện tại (`exit 0`).
Kiểm cờ trạng thái qua helper [verify-rehearsal-preflight.py](../../scripts/verify-rehearsal-preflight.py)
dùng điều kiện tường minh `if not valid: raise SystemExit("Preflight status mismatch")`
(tuyệt đối không dùng `assert`, để vẫn chặn đúng cả khi môi trường bật
`PYTHONOPTIMIZE=1` / `python3 -O`). Nếu preflight lỗi hoặc truyền nhầm manifest
khác chế độ (ví dụ đưa v1 vào official hoặc v2 vào pilot), bước kiểm trả mã khác `0`
và dừng ngay tại Bước A: có thể giữ JSON `pending`/chẩn đoán của lần lỗi đó trong
thư mục phiên lỗi để kiểm tra nhưng không ghi nhận `PASS`, không mở/render báo cáo
ở Bước B và không lấy JSON của phiên cũ làm chứng cứ.

Chốt lệnh Python trên máy demo qua `PYTHON_BIN="${PYTHON_BIN:-python3}"` (mặc định
dùng `python3` trên Linux/macOS hoặc máy không có alias `python`; trên Windows chỉ
có `python` trên `PATH`, hoặc `python3` chỉ là alias Microsoft Store không chạy được,
thì đặt `export PYTHON_BIN=python` trước khi chạy).

### 1. Tập offline (`PREPARED_PENDING_OFFICIAL_GATES` — dùng pilot)

1. Checkout đúng commit chuẩn bị và ghi `git rev-parse HEAD` vào biên bản của phiên mới.
2. **Bước A — Chạy riêng cổng preflight v1 vào thư mục phiên mới** (dùng `mkdir`
   không có `-p` trên thư mục phiên mới để không ghi đè hoặc đọc nhầm file cũ;
   nếu kiểm kèm receipt DAT-03 cá nhân thì truyền thêm `--local-receipt <PATH>`
   và `--expected-receipt-sha256 <SHA256>` vào `demo-preflight.py`, đồng thời thêm
   `--require-local-receipt` vào `verify-rehearsal-preflight.py`):

~~~bash
set -euo pipefail
PYTHON_BIN="${PYTHON_BIN:-python3}"
mkdir -p staging/demo-02
RUN_DIR="staging/demo-02/pilot-$(date -u +%Y%m%dT%H%M%SZ)"
mkdir "$RUN_DIR"
"$PYTHON_BIN" -B scripts/demo-preflight.py \
  --manifest config/demo/demo_package_manifest_v1.json \
  --output-report "$RUN_DIR/preflight-pilot.json" \
  --json
"$PYTHON_BIN" -B scripts/verify-rehearsal-preflight.py \
  --mode pilot \
  --preflight-json "$RUN_DIR/preflight-pilot.json"
~~~

   Bắt buộc **cả hai lệnh ở Bước A vừa chạy `exit 0`** và file mới
   `"$RUN_DIR/preflight-pilot.json"` đạt
   `overall_status="PREPARED_PENDING_OFFICIAL_GATES"`,
   `official_release_ready=false` (kể cả dưới `PYTHONOPTIMIZE=1` hoặc khi truyền
   `--local-receipt`). **Nếu lệnh lỗi hoặc truyền nhầm manifest v2 khiến trạng thái
   không khớp, dừng ngay tại Bước A: không chạy Bước B, không mở/render báo cáo và
   không dùng JSON của phiên trước.** Để kiểm lại bytes của kit trên đĩa, chạy
   verifier theo [hướng dẫn DAT-03](./DAT-03_OFFICIAL_RESEARCH_HANDOFF.md).
3. **Bước B — Chỉ sau khi Bước A `exit 0` trong đúng `"$RUN_DIR"`**, chạy unit tests
   và dựng report pilot gắn nhãn `DEVELOPMENT_ONLY` vào cùng `"$RUN_DIR"`:

~~~bash
set -euo pipefail
PYTHON_BIN="${PYTHON_BIN:-python3}"
"$PYTHON_BIN" -B -m unittest tests.test_demo_preflight
"$PYTHON_BIN" -B scripts/generate-experiment-report.py \
  --mode development \
  --input-json docs/evidence/EXP-04_PILOT_EVALUATION.json \
  --output-md "$RUN_DIR/MLI-04_DEVELOPMENT_ONLY.md"
~~~

### 2. Diễn tập official (`PASS_OFFICIAL_READY` — sau khi chốt `#150` và `#143`)

1. Checkout đúng commit đã chốt đủ `#150` (`MLQ-01`) và `#143` (`DEMO-01`), ghi
   `git rev-parse HEAD` vào biên bản của phiên mới.
2. **Bước A — Chạy riêng cổng preflight v2 vào thư mục phiên mới** (nếu truyền
   thêm `--local-receipt <PATH>` và `--expected-receipt-sha256 <SHA256>` vào
   `demo-preflight.py` thì thêm `--require-local-receipt` vào
   `verify-rehearsal-preflight.py`):

~~~bash
set -euo pipefail
PYTHON_BIN="${PYTHON_BIN:-python3}"
mkdir -p staging/demo-02
RUN_DIR="staging/demo-02/official-$(date -u +%Y%m%dT%H%M%SZ)"
mkdir "$RUN_DIR"
"$PYTHON_BIN" -B scripts/demo-preflight.py \
  --manifest config/demo/demo_package_manifest_v2.json \
  --output-report "$RUN_DIR/preflight-official.json" \
  --json
"$PYTHON_BIN" -B scripts/verify-rehearsal-preflight.py \
  --mode official \
  --preflight-json "$RUN_DIR/preflight-official.json"
~~~

   Bắt buộc **cả hai lệnh ở Bước A vừa chạy `exit 0`** và file mới
   `"$RUN_DIR/preflight-official.json"` có `overall_status="PASS_OFFICIAL_READY"`,
   `official_release_ready=true` và `pending_official_gates=[]` (kể cả dưới
   `PYTHONOPTIMIZE=1` hoặc khi truyền `--local-receipt`). **Nếu preflight lỗi hoặc
   đọc nhầm manifest v1 trả `PREPARED_PENDING_OFFICIAL_GATES`, helper thoát mã khác
   `0` và dừng ngay tại Bước A: giữ nguyên JSON chẩn đoán nhưng không ghi nhận
   `PASS`, không mở báo cáo official, không chạy Bước B render và không lấy JSON
   của thư mục phiên cũ làm chứng cứ.**
3. **Bước B — Chỉ sau khi Bước A `exit 0` trong đúng `"$RUN_DIR"`**, mở trực tiếp
   [báo cáo official MLI-04 đã ghim trên main](../evidence/MLI-04_OFFICIAL_READBACK_20261124.md)
   cùng [receipt E2E MLQ-01](../evidence/MLQ-01_E2E_20261125.json) đúng pin trong
   `demo_package_manifest_v2.json`. Nếu cần render lại bản kiểm chứng vào đúng
   `"$RUN_DIR"` theo SHA-256 LF của
   [evidence JSON MLI-04](../evidence/MLI-04_OFFICIAL_READBACK_20261124.json)
   (quy trình trong [runbook MLI-04](./MLI-04_OFFICIAL_READBACK.md)):

~~~bash
set -euo pipefail
PYTHON_BIN="${PYTHON_BIN:-python3}"
"$PYTHON_BIN" -B scripts/generate-experiment-report.py \
  --mode official \
  --input-json docs/evidence/MLI-04_OFFICIAL_READBACK_20261124.json \
  --evidence-sha256 d2d1ed3082cbcdc2b1c835a7ad315ca7d85f608d0fc32dab0aaee97efe6ef175 \
  --output-md "$RUN_DIR/MLI-04_OFFICIAL_READBACK.md"
~~~

*(Lưu ý trên Windows với `core.autocrlf=true`: `generate-experiment-report.py`
hash raw file bytes, nên nếu file checkout có CRLF, chuẩn hóa bản sao LF vào
`"$RUN_DIR/MLI-04_OFFICIAL_READBACK_20261124.json"` bằng Python binary
`write_bytes(...replace(b"\r\n", b"\n"))` — không dùng `>` của PowerShell để
tránh lệch UTF-16LE — rồi truyền bản sao LF đó vào `--input-json`.)*

4. Khi đã có kết quả diễn tập ba người sau `#150`/`#143`, ghi commit, đường dẫn
   và checksum JSON preflight của đúng phiên `"$RUN_DIR"`, thời lượng, người trình
   bày và kết quả chuyển fallback vào biên bản thật; giữ nguyên `NOT_RUN` cho tới
   khi thực sự thực hiện.

## Trình tự đề xuất cho ba vai

| Mốc | Vai đề xuất | Việc trình bày và bàn giao |
|---|---|---|
| 00:00–05:00 | Điều phối ETL | Nêu phạm vi rồi mở bản ghi QA-01. Chỉ run ID, publication ID và các snapshot Gold. Chuyển bằng tên dataset và Gold snapshot. |
| 05:00–11:00 | Dữ liệu và thí nghiệm | Mở evidence DAT-03 với nhãn EXPORTED. Trình bày dataset pin và kết quả EXP-04 theo đúng phạm vi. Ghi rõ `DEVELOPMENT_ONLY` khi dùng pilot. Bàn giao dataset ID và run ID cho phần đọc lại. |
| 11:00–16:00 | Kiểm chứng và báo cáo | Chỉ cách nối receipt, snapshot, Trino query và static report. Khi tập offline, dùng report pilot `DEVELOPMENT_ONLY` và nêu các gate còn chờ; khi diễn tập official (`PASS_OFFICIAL_READY`), mở [report official MLI-04](../evidence/MLI-04_OFFICIAL_READBACK_20261124.md) và [receipt E2E MLQ-01](../evidence/MLQ-01_E2E_20261125.json) đúng pin. Diễn giải kết quả là aftershock candidate hồi cứu. |
| 16:00–18:00 | Cả nhóm | Thử chuyển qua một phương án dự phòng, ghi thời lượng, lỗi, người xử lý và kết quả kiểm lại. Điều phối viên chốt blocker. |

Điều phối viên xác nhận người đứng từng vai trước buổi tập. Ba thành viên tự
đi qua phần của mình để xác nhận tiêu chí rehearsal.

## Phương án dự phòng

| Tình huống | Mở sẵn trên máy demo | Nhãn trình bày |
|---|---|---|
| Mất mạng hoặc nguồn không phản hồi | [QA-01 JSON](../evidence/QA-01_CURRENT_MONTH_20261023.json) và [QA-03 JSON](../evidence/QA-03-runtime.json) | `PINNED_REPLAY_EVIDENCE` |
| Drive hoặc Colab không mở được | Khi diễn tập official: [EXP-04 official](../evidence/EXP-04_OFFICIAL_REPRODUCTION.md) và receipt DAT-03 đã kiểm cục bộ (chỉ dùng [EXP-03 local smoke](../evidence/EXP-03-local-smoke.json) nhãn `DEVELOPMENT_ONLY` trong nhánh tập offline) | `LOCAL_VERIFIED_FALLBACK` |
| Docker/Trino thiếu tài nguyên | [Gold verification SQL](../evidence/GLD-04-verification.sql), [ML verification SQL](../../sql/ml/ml_verification_queries.sql), cùng [báo cáo official MLI-04](../evidence/MLI-04_OFFICIAL_READBACK_20261124.md) và [receipt E2E MLQ-01](../evidence/MLQ-01_E2E_20261125.json) khi diễn tập official (chỉ dùng [report pilot](../evidence/MLI-04_STATIC_REPORT.md) nhãn `DEVELOPMENT_ONLY` trong nhánh tập offline) | `STATIC_EVIDENCE_NO_STAGE_ETL` |
| Power BI/ODBC lỗi | Khi diễn tập official: [báo cáo official MLI-04](../evidence/MLI-04_OFFICIAL_READBACK_20261124.md), [receipt E2E MLQ-01](../evidence/MLQ-01_E2E_20261125.json) và [ML verification SQL](../../sql/ml/ml_verification_queries.sql) (chỉ dùng [report pilot MLI-04](../evidence/MLI-04_STATIC_REPORT.md) nhãn `DEVELOPMENT_ONLY` trong nhánh tập offline) | `CORE_ONLY_NO_POWER_BI_DEPENDENCY` |

Khi chuyển sang evidence tĩnh, đọc nhãn và phạm vi trước con số đầu tiên.
Giữ màn hình chia sẻ ở các file đã kiểm. Giữ nguyên dữ liệu và môi trường
pipeline trong suốt buổi trình bày.

## Điều kiện ghi nhận release candidate

| Cổng | Kiểm trước khi chốt |
|---|---|
| ETL và recovery | [QA-01](../evidence/QA-01_CURRENT_MONTH_ACCEPTANCE.md), [QA-02](../evidence/QA-02_RUNTIME_ACCEPTANCE.md) và [QA-04](../evidence/QA-04_RUNTIME_ACCEPTANCE.md) truy được về đúng scope, run hoặc publication và kết quả kiểm tra. |
| Import và báo cáo ML | [MLI-03](../task/tasks/MLI-03.md) (`#149`, [rerun adaptive](../evidence/MLI-03_ADAPTIVE_REPRODUCTION_20261124.json)), [MLI-04](../task/tasks/MLI-04.md) (`#144`, [readback 8/8 shard](../evidence/MLI-04_OFFICIAL_READBACK_20261124.md)) và [MLQ-01](../task/tasks/MLQ-01.md) (`#150`, [báo cáo E2E](../evidence/MLQ-01_E2E_20261125.md) / [receipt E2E](../evidence/MLQ-01_E2E_20261125.json)) đều đã `Done` trên `main` (`f420981`). |
| Security và runbook | [SEC-01](../evidence/SEC-01_CLOUD_20261119.md) và [DOC-01](../evidence/DOC-01.md) còn phù hợp với phạm vi demo; asset mở trên màn hình đã được kiểm. |
| Walkthrough | [DEMO-01](../task/tasks/DEMO-01.md) hoàn tất các gate official. Ba người hoàn thành walkthrough 15–20 phút, kiểm fallback và chốt không còn blocker Core. |
| Phát hành | HoaiTam xác nhận release candidate và tag đề xuất sau review. |

Sao chép [mẫu biên bản](./DEMO-02_REHEARSAL_RECORD.md) vào thư mục phiên mới
`"$RUN_DIR/rehearsal-record.md"` trước buổi tập (không ghi đè hoặc dùng lại
thư mục/JSON preflight của phiên trước).
Sau walkthrough, cập nhật thời lượng thực tế, người trình bày, checksum và
evidence tương ứng. Tiếp tục ghi `NOT_RUN` ở các cổng chưa thực hiện.
Preflight, tệp dự phòng, báo cáo official đã ghim (và report pilot `DEVELOPMENT_ONLY` riêng cho nhánh tập offline) dùng để chuẩn bị máy demo. Ghi quyết
định phát hành và tag khi đủ bằng chứng chính thức và HoaiTam xác nhận.
