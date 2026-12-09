# Danh mục task

Mỗi task là một file độc lập và là nguồn theo dõi chính cho phạm vi, dependency, trạng thái, assignee, reviewer và evidence. Khi nhận task, agent phải đọc file của task trước rồi mới đọc tài liệu khối và đặc tả kỹ thuật liên quan.

## Cách cập nhật

1. Đổi `status` và mục **Theo dõi** sang `In Progress` ngay sau khi tạo branch.
2. Điền assignee; nếu có reviewer thì reviewer phải là người khác assignee.
3. Chỉ đánh dấu checklist khi có test/evidence kiểm tra được.
4. Dùng `Needs Update` khi một task từng hoàn tất nhưng baseline/contract mới
   làm deliverable cũ chưa còn đủ. Khi công việc còn chờ kiểm tra để hoàn tất, dùng `Review`; khi deliverable,
   acceptance criteria, test/check, evidence và docs đã đạt thì chuyển sang
   `Done` trước khi bàn giao.
5. Ghi link PR vào **Evidence / PR** khi PR đã được mở; chưa có link PR không
   chặn `Done` nếu evidence cục bộ đã đủ.

Trạng thái hợp lệ: `Backlog`, `Ready`, `In Progress`, `Review`, `Blocked`, `Needs Update`, `Done`.

Sau khi cập nhật task, chạy `make check-task-status` để đối chiếu trạng thái
frontmatter, mục `Theo dõi` và dòng index. Check này cũng nằm trong `make test`
và `make check` để phát hiện trạng thái bị lệch khi tích hợp các branch.

## Tổng quan

**EVAL-05 Done:** [Báo cáo tổng kết thực nghiệm](../../evidence/EVAL-05_FINAL_EVALUATION.md)
khép lại EVAL-01–05; ghi N/A cho các chỉ số cần nhãn độc lập và tách riêng
benchmark định dạng tùy chọn chưa chạy. Toàn danh mục (86 task) có 84 Done,
2 In Progress và 0 Backlog.

**EVAL-04 Done:** [Hình phân cụm và biểu đồ theo thời kỳ](../../evidence/EVAL-04_OFFICIAL_FIGURES.md)
dùng góc nhìn tọa độ 2×2 cho slide chính, giữ hình thời gian bổ sung; không fit lại.

**EVAL-03 Done:** [Đối chiếu với Chu & Beroza (2022)](../../evidence/EVAL-03_PAPER_COMPARISON.md)
ghép 65/80 dòng trận chính trong phụ lục, không so count vì khác điều kiện đếm.

**EVAL-02 Done:** [So sánh bốn phương pháp trên hai tập](../../evidence/EVAL-02_OFFICIAL_METHOD_COMPARISON.md)
đã đối soát đủ 8 dòng và ghi mẫu số từng chỉ số.

**02/12 — EVAL-01 Done:** [Bảng dữ liệu và đối chiếu nhãn](../../evidence/EVAL-01_DATASET_AND_REFERENCE_LABELS.md)
đã chốt hai tập chính thức; không đủ nhãn độc lập để tính Precision/Recall/F1.

**01/12 — Tuần cuối:** HoaiTam nhận [5 task đánh giá](#đánh-giá-tuần-cuối), 15h trong 5 ngày.

**25/11 — MLQ-01 Done:** [Receipt E2E](../../evidence/MLQ-01_E2E_20261125.json)
`PASSED` với 4 trace REPRODUCTION và 1 EXTENSION WINDOW; checksum lỗi không
tạo CANDIDATE, rerun Adaptive giữ nguyên snapshot/count. [DEMO-01](./DEMO-01.md)
có thể ghim receipt và walkthrough bằng đúng evidence.

**24/11 — MLI-04 Done:** [Official REPRODUCTION](../../evidence/MLI-04_OFFICIAL_READBACK_20261124.md)
đã `VERIFIED` với 8/8 shard và 36/36 truy vấn snapshot. Hai receipt Adaptive giữ
nguyên sau [rerun MLI-03](../../evidence/MLI-03_ADAPTIVE_REPRODUCTION_20261124.json).

**16/11 — DEMO-01 In Progress (ThanhTris):** Chuẩn bị manifest ghim bằng chứng đại diện, kịch bản demo 15–20 phút, 4 fallback và preflight checker offline ([gói demo](../../runbooks/DEMO-01_DEMO_PACKAGE.md)); lúc đó chờ `MLI-04` và `MLQ-01` để chốt official pins.
**17/11 — DAT-03 Done:** đã đối chiếu catalog288tháng, Gold Published/rerun,
hai official collections EXPORTED và receipt thật cùng kitv4 trên ba máy.
[Đối chiếu acceptance](../../evidence/DAT-03_FINAL_ACCEPTANCE_20261116.md).
Trước khi thêm kế hoạch tuần cuối: 79/81 Done, 0 Needs Update, 1 Backlog, 1 In Progress sau nghiệm thu
[EXP-02](../../evidence/EXP-02_OFFICIAL_REPRODUCTION.md),
[EXP-03](../../evidence/EXP-03_OFFICIAL_REPRODUCTION.md) và
[EXP-04](../../evidence/EXP-04_OFFICIAL_REPRODUCTION.md) và
[EXP-05](../../evidence/EXP-05_EXTENSION_EVALUATION.md). EXP-04 phát hành rule
v2 sau khi đối soát cả hai upstream; import và rerun EXP-03 Adaptive đã chốt qua #149.
SEC-01 Done trong phạm vi đồ án: [đối soát và ngoại lệ ACL 19/11](../../evidence/SEC-01_CLOUD_20261119.md).
Các mốc bên dưới giữ lịch sử, không thay scientific approval.

**24/11 — MLI-03 Done:** [Import và rerun Adaptive REPRODUCTION](../../evidence/MLI-03_ADAPTIVE_REPRODUCTION_20261124.json)
giữ nguyên 2/2 receipt `CANDIDATE`, 6 snapshot pins và counts. Nghiệm thu ở
namespace QA riêng; không thay acceptance EXTENSION của [MLQ-01](./MLQ-01.md).

**17/11 — OPS-01 Done (HoaiTam):** backup13bảng/77objects/14artifacts và
restore prefix/namespace/DB mới; Trino signatures/rerun/ML joins, Airflow
schema và secret scan đạt. [Evidence](../../evidence/OPS-01_BACKUP_RESTORE_20261117.md),
[hướng dẫn](../../runbooks/OPS-01_BACKUP_RESTORE.md). Scope smoke đại diện,
không full disaster recovery/official experiment hoặc SEC-01 cloud acceptance.
DAT-03 closure đã merge [PR #136](https://github.com/HoaiTam/japan-earthquake-etl/pull/136).

**17/11 — QA-05 Done (HoaiTam, local chưa push):** profile chỉ đọc Gold288tháng,
26SELECTs/118,366s, A/B session concurrency1/2 và17resource samples; không tăng
OOM, six pins/services giữ nguyên. Giữ concurrency1 và file/tháng hiện có.
[Evidence](../../evidence/QA-05_RESOURCE_PROFILE_20261117.md),
[runbook](../../runbooks/QA-05_RESOURCE_PROFILE.md); không full ETL/scientific acceptance.

**16/11 — BI-01 Done (ThanhTris):** Kết nối ODBC Import 8 bảng Power Query M trên Power BI Desktop Windows 11 qua Trino snapshot `pub-202302-001` đã nghiệm thu; giữ scope Stretch connectivity ([evidence](../../evidence/BI-01_POWER_BI_IMPORT.md)).

**16/11 — DAT-03 portability:** ThanhTris đã tải đúng ZIPv2 nhưng phát hiện hai
lỗi verifier Windows. Bản vá cùng PR #131 dùng PurePosixPath/UTC epoch integer,
không ETL/export lại hoặc đổi20collection files. 36loader/kit +43CI tests và
all-shard fresh restore kitv4 trên HoaiTam đạt; native Windows/Linux CI PASS
trên `ed655bd` sau khi pin Python tzdata chỉ cho Windows. Actual Windows
receipts chưa tự coi PASS. [Evidence](../../evidence/DAT-03_WINDOWS_HANDOFF_20261116.md),
[release/hướng dẫn hiện hành](../../runbooks/DAT-03_OFFICIAL_RESEARCH_HANDOFF.md).
DAT-03 giữ In Progress, không giảm acceptance hoặc tự fake receipts để Done.

**15/11 — DAT-03 continuation:** owner đã duyệt thiết kế/đo profile90.000/window,
giữ science và các guard khác; sau measured capacity/regression/fresh preflight
mới chạy official collections. Cùng PR #131, giữ In Progress; note "chưa duyệt
trên40k" bên dưới là lịch sử trước quyết định này.
[Actual90k](../../evidence/DAT-03_OFFICIAL_COLLECTIONS_20261115.md): benchmark và
fresh preflight2/2, hai EXPORTED/rerun/all-shard loaders,311+13SQL, paired release/
fresh restore/Drive roundtrip PASS. [Hướng dẫn nhận](../../runbooks/DAT-03_OFFICIAL_RESEARCH_HANDOFF.md),
390.374features/239mainshocks/6shards. Có receipt HoaiTam; giữ In Progress chờ
receipt thật ThanhTris/rosy179, không tự scientific approval hoặc tạo hộ receipt.

**15/11 — DAT-03 phần 3 In Progress:** official PREPARED coverage adapter,
read-only capacity gate rồi hai collection export/lifecycle/registry thật,
loader/rerun/release; không đổi flags hoặc giả legacy receipts để mở gate.
Hai preflight thật v1 BLOCKED_RESOURCE, không ML writes; owner duyệt kiểm chứng
profile40.000 đã PASS98,107giây, nhưng EXTENSION còn max83.504/window, chưa được
tự nâng cap. V2 metadata prepared, chưa fresh real v2 preflight/build;0bảng ML.
[Evidence phần 3](../../evidence/DAT-03_PREPARED_ML_20261115.md); giữ In Progress.

**15/11 — DAT-03 phần 2 đạt:**
[evidence](../../evidence/DAT-03_PORTABLE_GOLD_20261115.md).
Six-table Gold Published tại namespace mới đã duyệt; Trino 139 + 41 calls,
rerun 139 + 15 calls giữ SHA/six pins/history 1/table. Own lease release, runtime
idle/services unchanged; giữ original failure và scoped recovery provenance.
Giữ In Progress cho official collections/EXPORTED, loader/release và receipts ba máy.
Các note “chưa Gold” bên dưới là lịch sử trước phần 2; không fake legacy readiness.

**15/11 — DAT-03 portable importer phần 1:**
[contract](../../specs/DAT03_PREPARED_CATALOG.md),
[evidence](../../evidence/DAT-03_PORTABLE_IMPORT_20261115.md).
Adapter PREPARED baseline163 + worker125 tháng đã có full receipt27/27batch,
288tháng;4.488.650canonical/4.489.823bridge,global reconciliation cân bằng.
Independent reuse PASS, catalog SHA không đổi; phần1 hoàn tất kỹ thuật.
Không ghi Gold/official export;
giữ In Progress, không coi component này là Done toàn DAT-03.

**15/11 — DAT-03 In Progress:** [capacity/provenance](../../evidence/DAT-03_CAPACITY_PROVENANCE_20261115.md)
đạt event/bridge6.012.210 stress rows mỗi bảng và74→37 source mapping có physical
readback. Chưa có versioned Gold importer/coverage adapter, unified publication
hoặc official exports/receipts. Các blocker startup capacity14/11 là lịch sử.

**14/11 — DAT-03 portable readback:** nhận đủ original follow-up Trang/Trí,
Java kiểm125/125tháng worker qua13batch/42groups, không bung dataset hoặc ghi Gold.
[Evidence](../../evidence/DAT-03_PORTABLE_READBACK_20261114.md),
[runbook](../../runbooks/DAT-03_PORTABLE_READBACK.md). **In Progress**; còn actual
unified Gold288tháng/Trino, official exports và receipts ba máy. Các ghi chú chờ
24+23/2+1metadata trước đây giữ làm lịch sử, không yêu cầu gửi lại.

**Hiện hành12/11 (cập nhật BI-01 Done & DEMO-01 In Progress 16/11):** 65/81 Done,5 Needs Update,9 Backlog,2 In Progress (DAT-03, DEMO-01).
**Lịch sử14/11 — byte audit trước follow-up / PR #131:** [Byte audit mới](../../evidence/DAT-03_BYTE_AVAILABILITY_20261114.md)
đạt119/119payload refs Trí,144/144Trang,37/37source refs mỗi worker bằng
bytes tái dùng có cùng SHA/size trên coordinator. Trang114metadata đã matched;
còn identities/current-head metadata, complete Iceberg graph và actual
integration/export/receipts. **In Progress**, không chứng nhận original S3keys.
**13/11:** HoaiTam tiếp tục DAT-03 inventory tái dùng payload từ main #128;
giữ In Progress, chưa nghiệm thu catalog hợp nhất hoặc official export.
[Actual payload inventory13/11](../../evidence/DAT-03_PAYLOAD_REUSE_20261113.md):
100/119refs Trí có sẵn, delta1content595bytes; Trang còn114metadata objects.
[DAT-03 actual metadata audit](../../evidence/DAT-03_LINEAGE_FRONTIER_20261112.md): first-hop và Trí next-hop matched; [ThanhTris frontier metadata](../../evidence/DAT-03_LINEAGE_ThanhTris_METADATA_20261112.md) đã bàn giao; chưa official integration/export.
[Kế hoạch tuần9,6task/người](../WEEK_9_REPLAN_20261111.md),
[đối soát PR/acceptance](../../evidence/TASK_STATUS_AUDIT_20261111.md).
Tại mốc này, COL-03 Done sau #117; #124 merge implementation, MLI-04 còn official parity.
Các mốc bên dưới là lịch sử. Năm task dở chuyển Needs Update theo yêu cầu
owner11/11, không sửa lịch sử thành từng Done; khi thực sự tiếp tục đổi In Progress.

**DAT-03 14/11 — nghiệm thu 114 objects frontier rosy179 trên Drive:** Hoài Tâm đã tải và đối soát độc lập gói `rosy179-dat03-lineage-frontier.zip` (101.446 bytes, SHA-256 `0dd1c504f27489709c46748b313e9f764ecfc25a58ef50a2699cbcf0626e8453`): đủ 114/114 objects gốc khớp 100% SHA-256 (92 Silver manifests + 22 Gold parent commits), không thiếu/thừa metadata, không duplicate ZIP members. Cổng 1 tiếp tục MỞ chờ follow-up metadata `config/research/dat03_lineage_rosy179_followup_20261114.json` (PR #131: 22 parent identities + head `orc07-22b5e7647a3df9ed83370139e11c48048845ee8f` = 24 pinned objects + 23 publication URIs) và phần đối soát ThanhTris. Công cụ `scripts/pack-worker-lineage.py` và test harness hỗ trợ `AWS_SESSION_TOKEN`, cô lập mocking boto3 an toàn đạt 51 tests PASS (toàn bộ 73/73 worker tests PASS). [Evidence](../../evidence/DAT-03_PROGRESS.md). Giữ Needs Update / In Progress chờ nghiệm thu 4 cổng.

**DAT-03 05/11 — đối soát 288 tháng và 75/75 provenance ThanhTris:** đối soát offline
xác nhận đủ 288/288 tháng qua 4 gói phân đoạn (101 nền, 62 HoaiTam, 62 ThanhTris,
63 rosy179), 0 gap và 0 overlap. Provenance ThanhTris đạt 75/75 objects khớp 100%
SHA-256. [Evidence](../../evidence/DAT-03_INTEGRATION_EVIDENCE_288_MONTHS.md).
Cả hai worker đã đưa đủ first-hop provenance lên Drive (ThanhTris: 75/75, rosy179: 83/83)
và được đối chiếu độc lập khớp 100% SHA-256. Còn 4 cổng kỹ thuật: đối soát transitive lineage
(Cổng 1), tích hợp catalog/khử trùng ranh giới (Cổng 2), official ML export cho 2 split
REPRODUCTION/EXTENSION (Cổng 3) và 3 receipts (Cổng 4). Task In Progress.

**DAT-03 29/10 — range recovery:** có [bản vá và hướng dẫn máy rosy179](../../runbooks/DAT-03_RANGE_RECOVERY.md)
cho session952973b42c8d4570b653ece99c79ed78 bị ngắt ở Verify sau COMMITTED.
Giữ failed evidence, không quarantine/skip. Báo cáo33/63 của chủ máy chưa
được cộng thành acceptance; chờ actual recovery trên máy đó. Task In Progress.

**Phân công lịch sử — tuần7, 02–08/11/2026:**
[kế hoạch Colab ba khối](../WEEK_7_COLAB_PLAN.md) và
[setup đầy đủ](../../runbooks/WEEK_7_COLAB_SETUP.md). HoaiTam khối1
(DAT-03 pilot/EXP-01/COL-01/DOC-01/SEC-01), rosy179 khối2
(EXP-02/COL-02/COL-03), ThanhTris khối3 (EXP-03/COL-04/EXP-04/MLI-04).
EXP-01 Done cho cloud harness01/11 qua Colab CPU thật/ba parity/output readback;
local nghiệm thu cũ vẫn giữ. COL-01 Done ngày02/11 sau fresh Colab Run all và
[output ZIP readback](../../evidence/COL-01_PILOT_EDA_20261102.md).
COL-02 Done ngày 05/11: fresh Colab CPU đạt 9 configs + DBSCAN_C1 rerun;
actual notebook và ZIP đã tải về, independent readback đủ 75 files/10 parity đạt.
[Evidence và pins](../../evidence/COL-02_COLAB_20261104.md),
[runbook](../../runbooks/COL-02_COLAB_ACCEPTANCE.md). Chỉ development pilot,
không scientific approval hoặc receipt chạy của cả nhóm.
Trạng thái COL-03/04 theo file task và bảng bên dưới, không suy ra từ kế hoạch gốc.
EXP-03 chuyển owner ThanhTris; kế hoạch không tự
chứng nhận các task đã chạy Colab.
Week metadata task cũ là lịch triển khai gốc, carryover tuần7 tại kế hoạch mới.
Các ghi chú phân công tuần5 bên dưới giữ làm lịch sử, không là roster hiện hành.

**DAT-03 28/10:** accepted134/288 đến2011-02 (46,528%), Drive partial134tháng.
[Evidence](../../evidence/DAT-03_DRIVE_RANGES_20261028.md).
[Agent team setup](../../runbooks/DAT-03_TEAM_START.md) chốt range/pins và
CLI plan/verify-inputs; chưa range ETL/portable merge/USGS transport acceptance.
Task vẫn In Progress. Mốc rollout cũ bên dưới giữ làm lịch sử.

DAT-03 tối27/10: automation đã hủy; Docker mở lại để benchmark chỉ đọc.
Recovery cũ bị gián đoạn, không còn active nhưng thiếu terminal receipt;
accepted vẫn113/288. Primary provenance whole-query16,47s so16bucket88,70s,
cùng0vi phạm; opt-in component chưa được bật trong pinned recovery.
[Evidence](../../evidence/DAT-03_VERIFICATION_BENCHMARK_20261027.md).
Các ghi chú "đang chạy" bên dưới là lịch sử trước khi Docker dừng.

Chỉ đạo DAT-03 mới nhất27/10: chỉ hoàn tất recovery batch06–11/2009 rồi dừng;
không mở batch12/2009/normal continuation. Chưa có acceptance mới ngoài113.

DAT-03 chiều27/10: accepted113/288 đến2009-05 (39,236%),12/62tháng phần
HoaiTam. Batch06–11/2009 commit nhưng verify/recovery V1 failed. Bản vá V2
SELECT-only polling300s (write/default120s/không retry) qua13metadata+actual
slow-query probe58,637s/0vi phạm; recovery riêng không Spark/ETL replay đang
chạy, chưa cộng tháng mới. Owner cho phép sau17:00, tối đa2h/phiên.
[Evidence mới](../../evidence/DAT-03_CATALOG_VERIFY_RECOVERY_200906.md).

DAT-03 cập nhật27/10: đã phục hồi publication batch06–11/2008 trên commit cũ,
13/13 preflight và186actualSQL/own release đạt, không ETL replay. Host capture
allowlist lỗi đã chẩn đoán/lưu own dead lock/recapture chỉ đọc, latest và SHA
report đạt107/288 (37,153%) đến2008-11,1.137.791canonical/bridge. Đã mở phiên
tiếp từ2008-12, tối đa18tháng; không cộng tháng active. Vẫn In Progress cho
full catalog/export/receipts ba máy.
[Evidence mới](../../evidence/DAT-03_CATALOG_RECOVERY_20261027.md).

- Tổng số task: **86**.
- Foundation: **9 task `Done`**, FND-01 đã nghiệm thu runtime của lifecycle mới ngày 2026-10-15.
- Tại mốc lập kế hoạch 12/11, **5** task `Needs Update`: EXP-02/03/04, MLI-04, SEC-01; DAT-03 khi đó còn In Progress. EXP-01 cloud harness tuần7 đã Done, không thay security/session audit.
- Core: **78 task**.
- Stretch: **8 task**.
- Tổng effort task: **431 giờ**; 416h trước tuần cuối (364 + 16 + 6 + 16 + 14), cộng 15h EVAL-01..05.
  Phân bổ: 12h data-readiness trước tuần 3, 404h trong lịch 8 tuần và 15h đánh giá tuần cuối.
  Capacity tăng tốc là đề xuất, không phải khả năng thực tế đã xác nhận.

Phân công lịch sử: [Kế hoạch tuần 5](../WEEK_5_PARALLEL_PLAN.md),
19–25/10/2026, đồng bộ 22/10 theo bảng gần nhất: **11 task giao việc/61h +
4 task mở đường/25h = 15 task Core/86h**; HoaiTam 31h, ThanhTris 21h,
rosy179 34h. MLI-02 chuyển rosy179; DOC-01/QA-04/EXP-03 về tuần 5.
ORC-06 giữ HoaiTam. Giữ 4h nghiệm thu tồn + 20h review thì tổng budget tham
khảo 110h, chưa xác nhận capacity; effort bao gồm task Done, không phải giờ còn lại.
ORC-06/07 bổ sung implementation full-month state/real adapters, không dồn vào
QA-01 5h. QA-01 **Done cho operational current-month v2**; ngày 22/10 owner chọn bổ sung
[thiết kế current-month/as-of-cutoff](../../specs/CURRENT_MONTH_AS_OF_CUTOFF.md)
cho daily 2026; planner vẫn DESIGN_ONLY. Source/Silver và Gold/publication
standalone components đã có trên PR #96; Gold có Iceberg local/SQL fixture
tests và ML guards. Scheduled 23/10 sau owner-authorized recovery đạt 8/8 task,
collector v2 PASSED, 58 events/six snapshots/42 SQL. Giữ PROVISIONAL/OBSERVED_AS_OF,
research/ML flags false; daily đã pause. Không chứng nhận default cached-image
preflight hoặc first-attempt/on-time SLA. Xem
[evidence](../../evidence/QA-01_CURRENT_MONTH_ACCEPTANCE.md). Các work packages
current-month ngoài scope chưa có task ID/effort riêng, không cộng ngầm vào
budget 402h. Catalog nghiên cứu thật được tách riêng DAT-03 ngày 24/10.
ORC-02 đã Done sau nghiệm thu live 2026-10-15:
scheduled/first/rerun/contention, 7 tasks mỗi daily run và pause/lease readback đạt;
xem [evidence](../../evidence/ORC-02_LIVE_ACCEPTANCE.md).
FND-01 đã Done: cold/warm startup, hai foundation smoke và hai USGS live smoke
đạt; [evidence](../../evidence/FND-01_LIVE_ACCEPTANCE.md).
SEC-01 **Needs Update cho Drive handoff26/10**; local acceptance **Done** owner duyệt ngày23/10 giữ làm lịch sử:
audit source/history/logs/config/runtime và 5 handoff artifacts đạt, fresh 15
permission checks đạt, findings=0/pending=0. Owner nay duyệt upload pilot và
25JMA sources lên Drive; đã mở lại SEC-01 trước transfer, scoped payload/ACL/
remote readback đạt. Còn identity/receipts hai máy thành viên, chưa full cloud
acceptance. [Drive handoff26/10](../../runbooks/DAT-03_DRIVE_DATA_HANDOFF.md). Xem
[evidence SEC-01](../../evidence/SEC-01_LOCAL_ACCEPTANCE_20261023.md).
MLD-02/03 giữ assignee rosy179, reviewer HoaiTam; task mới reviewer unassigned.
MLI-02 **Done technical component 24/10**: real build DAG first/rerun 12/12,
registry/pins/checksums và local loader đạt trên synthetic fixture đủ 225 tháng;
negative unpublished input dừng trước lease. Rerun có Docker shutdown/recovery
ở validate try 2, không first-attempt SLA. Cả daily/MLI DAG đã pause, deployment
cũ được khôi phục; không mở research/Colab/scientific gates. Xem
[evidence](../../evidence/MLI-02_RUNTIME_ACCEPTANCE.md).
[Kế hoạch tuần 4](../WEEK_4_PARALLEL_PLAN.md) và [nhóm mở đường tuần 4](../WEEK_4_PREP_GROUP.md)
là mốc lịch sử 89h Core, không cộng lại effort đã làm. BI-02 dời tuần 8.
DAT-02 mới giao HoaiTam, 6h; Jupyter pilot trước, Colab chỉ sau local gate
EXP-02 PASSED. QA-04 từng dời tuần 6 ở mốc cũ, nay đưa lại tuần 5 và đã Done;
không giảm scope recovery. Ngày 24/10 thêm DAT-03, 16h estimate ban đầu ở tuần 6:
77 task/402h, không cộng lại vào budget tuần 5. DAT-03 còn In Progress cho
catalog thật và receipts ba người; pilot dùng ngay không thay research acceptance.
[Storage26/10](../../evidence/DAT-03_INCREMENTAL_OBSERVATIONS_20261026.md) đã
migrate10host copies thành shared CAS/descriptors, real read-only capture và
full restore101 đạt; chưa ETL mới hoặc official export. Task vẫn In Progress,
dùng host tooling mới, không xóa blobs hoặc chạy ignored helper cũ.
[Mới nhất26/10 — DAT-03 catalog](../../evidence/DAT-03_CATALOG_ROLLOUT.md):
event/bridge probes43copies đủ full-profile upper bound đã16/16 mỗi bảng;
controller đã nghiệm thu101/288tháng (35,069%) đến2008-05, session v2 exit0/2545,568s/
own release, no pending; source cutoff giữ nguyên. Coordinator dừng sạch sau
COW vì physical host free3.913.068.544bytes dưới reserve4GiB; fresh postflight
healthy/idle/lease-empty. Cần thêm dung lượng trước resume2008-06, không xóa
source/warehouse/log/evidence hoặc nới guard. [Phiên26/10 và bàn giao101](../../evidence/DAT-03_OVERNIGHT_20261026.md#dừng-sạch-tại-checkpoint101).
Nhánh official collection
opt-in đang nghiệm thu component, chưa actual full-period export. Chưa288tháng hoặc official
collection export/receipts ba máy; DAT-03 vẫn In Progress. Các trial fail bên
dưới là lịch sử, không phải kết quả full-scale probes mới.
Sau PR #100 merge, [chuẩn bị rollout DAT-03](../../evidence/DAT-03_ROLLOUT_CAPACITY.md)
có fresh JMA pins/288-month plan và12 USGS captures; capacity chưa đạt,
Trino-only trial late healthy; scheduler/DAG processor từng unhealthy rồi tự
healthy trở lại, không agent restart. Chưa
đạt full32copy stress query90s sau readiness, postflight unchanged. Chưa
chạy catalog toàn kỳ hoặc official collection export; giữ DAT-03 In Progress.
[Phiên giảm tải bổ sung](../../evidence/DAT-03_LIGHT_SESSION.md) đã khôi phục
đúng4container/9healthy,5service giữ nguyên; full-query memory gate512MB,
3bucket đạt rồi timeout ở bucket3. Không full capacity, không đổi DAT-03 Done.
DAT-03 bước 1/2 ngày 24/10: parser v1.2 giữ đủ 18 depth records; profile 25
archive có 4.793.337 accepted/0 parser rejects, overlay 2024 chỉ nguồn biên.
[Evidence](../../evidence/DAT-03_RESEARCH_PROFILE_ACCEPTANCE.md) không thay
full Spark/Gold/Trino/MLI export hoặc capacity acceptance; task vẫn In Progress.
DAT-03 bước3 có [collection preparation v1](../../specs/RESEARCH_COLLECTION.md)
và local Spark/Parquet tests; bước4 bounded real-source runtime có
[evidence riêng](../../evidence/DAT-03_COLLECTION_BOUNDED_E2E.md). Không thay
full225+63-month source proof, official collection export hoặc receipts ba máy.
Bước4 từng dừng2/4cases khi verify2016-04/Trino restart; failed evidence gốc
giữ nguyên. [Khối2 ngày25/10](../../evidence/DAT-03_CONTINUATION.md) đã đạt4/4
cases/six pins/SQL/SHA/rerun/retention và release own lease sau memory fix có
phê duyệt, chỉ recreate Trino.124.969 canonical cộng dồn, không full research.
PR #100 đã merge ngày25/10 vào main8ef6c41; DAT-03 tiếp tục khối3 capacity/full
catalog và khối4 official collection export trên feat/dat-03-research-rollout.
Hai khối chưa được nghiệm thu; receipts ba máy vẫn là gate riêng của khối5.
Ngày25/10 owner yêu cầu làm lại khối 1: bổ sung [chẩn đoán/recovery preflight
chỉ đọc](../../runbooks/DAT-03_RECOVERY.md); không resume/publish/release trong
khối này, không thay acceptance khối 2 hoặc chuyển DAT-03 Done.
Khối 1 đã đạt [13/13 live metadata preflight](../../evidence/DAT-03_RECOVERY_PREFLIGHT.md)
ngày25/10; giữ exact pins/lease, không kết luận root cause/capacity đã xử lý.
Ready chỉ khi hard dependencies Done; Backlog được làm fixture/interface trước,
không dùng mock/pilot chưa đủ coverage làm evidence nghiệm thu thật.

## Foundation

| Task | Tuần | Workstream | Scope | Priority | Effort | Trạng thái |
|---|---:|---|---|---|---:|---|
| [PLN-01](./PLN-01.md) - Chốt scope, KPI và Definition of Done | 1 | Planning | Core | P0 | 4h | Done |
| [REP-01](./REP-01.md) - Scaffold cấu trúc repository | 1 | Repository | Core | P0 | 4h | Done |
| [CFG-01](./CFG-01.md) - Thiết lập cấu hình và secret hygiene | 1 | Configuration | Core | P0 | 3h | Done |
| [CMP-01](./CMP-01.md) - Tạo Docker Compose network và volumes | 1 | Platform | Core | P0 | 5h | Done |
| [MIO-01](./MIO-01.md) - Cấu hình MinIO và bucket init | 1 | Storage | Core | P0 | 5h | Done |
| [AFL-01](./AFL-01.md) - Cấu hình Airflow local | 1 | Orchestration | Core | P0 | 7h | Done |
| [SPK-01](./SPK-01.md) - Cấu hình Spark standalone và Java build | 1 | Compute | Core | P0 | 6h | Done |
| [QRY-01](./QRY-01.md) - Cấu hình Iceberg REST Catalog và Trino | 1 | Serving | Core | P1 | 7h | Done |
| [FND-01](./FND-01.md) - Tạo smoke checklist cho môi trường | 1 | QA | Core | P0 | 4h | Done |

MIO-01 được kiểm chứng lại ngày 2026-10-13: client source build pin tag/commit,
init/smoke local không pull Quay; cold init/rerun/write-read và Bronze delete-denied
đạt trên MinIO QA tmpfs riêng. Assignee `HoaiTam`, reviewer `unassigned`; xem
[evidence pinned client](../../evidence/MIO-01_PINNED_CLIENT.md).
Acceptance component này không thay full-stack; FND-01 đã có
[nghiệm thu riêng](../../evidence/FND-01_LIVE_ACCEPTANCE.md) ngày 2026-10-15.

SPK-01 được kiểm chứng lại ngày 2026-10-08 sau hotfix Docker builder thiếu
fixture/inventory; assignee `HoaiTam`, reviewer `unassigned`. Xem
[evidence build/Java 17/Spark runtime](../../evidence/SPK-01_DOCKER_BUILD_INPUTS.md).

## A - Hợp đồng dữ liệu

| Task | Tuần | Workstream | Scope | Priority | Effort | Trạng thái |
|---|---:|---|---|---|---:|---|
| [CON-01](./CON-01.md) - Chốt phạm vi USGS và JMA | 2 | Source scope | Core | P0 | 5h | Done |
| [CON-02](./CON-02.md) - Thiết kế Bronze object và manifest | 2 | Bronze contract | Core | P0 | 5h | Done |
| [CON-04](./CON-04.md) - Chuẩn bị fixture và ma trận test dùng chung | 2 | Fixtures | Core | P1 | 3h | Done |
| [CON-03](./CON-03.md) - Thiết kế mô hình dữ liệu Silver, Gold và ML | 2 | Data model contract | Core | P0 | 6h | Done |
| [DAT-01](./DAT-01.md) - Chuẩn bị bộ dữ liệu mẫu thật từ USGS và JMA | 3 | Shared real samples | Core | P0 | 3h | Done |
| [DAT-02](./DAT-02.md) - Tạo dataset pilot nhỏ để test trên Jupyter | 5 | Jupyter development pilot | Core | P0 | 6h | Done |
| [DAT-03](./DAT-03.md) - Chuẩn bị catalog nghiên cứu thật và bàn giao dataset dùng chung | 6 | Verified research data and team handoff | Core | P0 | 16h | Done |

DAT-03: [range worker + frozen USGS2023](../../runbooks/DAT-03_RANGE_WORKER.md)
và portable integration/full catalog/official export đã qua actual acceptance;
[receipt ba máy và nghiệm thu cuối16/11](../../evidence/DAT-03_FINAL_ACCEPTANCE_20261116.md)
đã đủ. Không suy unit PASS hoặc pilot receipt thành full research acceptance.

## B - USGS Bronze

| Task | Tuần | Workstream | Scope | Priority | Effort | Trạng thái |
|---|---:|---|---|---|---:|---|
| [USG-01](./USG-01.md) - Đặc tả request USGS và cấu hình runtime | 2 | Request configuration | Core | P0 | 5h | Done |
| [USG-02](./USG-02.md) - Xây USGS HTTP client có retry an toàn | 2 | HTTP client | Core | P0 | 6h | Done |
| [USG-03](./USG-03.md) - Validate và lưu USGS raw vào Bronze | 2 | Bronze writer | Core | P0 | 7h | Done |
| [USG-04](./USG-04.md) - Tích hợp USGS ingest vào Airflow | 2 | Airflow integration | Core | P0 | 4h | Done |
| [USG-05](./USG-05.md) - Kiểm thử USGS đến Bronze | 2 | QA | Core | P0 | 4h | Done |
| [USG-06](./USG-06.md) - Kết nối live runner và ghi USGS thật vào Bronze | 2 | Live Bronze integration | Core | P0 | 4h | Done |

## C - JMA Bronze

| Task | Tuần | Workstream | Scope | Priority | Effort | Trạng thái |
|---|---:|---|---|---|---:|---|
| [JMA-01](./JMA-01.md) - Lập danh mục 40 năm archive JMA | 3 | Archive inventory | Core | P0 | 5h | Done |
| [JMA-02](./JMA-02.md) - Xây JMA downloader và phát hiện file thay đổi | 3 | Downloader | Core | P0 | 6h | Done |
| [JMA-03](./JMA-03.md) - Validate và lưu JMA archive vào Bronze | 3 | Bronze writer | Core | P0 | 7h | Done |
| [JMA-04](./JMA-04.md) - Tạo workflow ingest JMA theo năm | 4 | Backfill orchestration | Core | P0 | 5h | Done |
| [JMA-05](./JMA-05.md) - Kiểm thử JMA đến Bronze | 4 | QA | Core | P0 | 4h | Done |

## D - Silver đa nguồn

| Task | Tuần | Workstream | Scope | Priority | Effort | Trạng thái |
|---|---:|---|---|---|---:|---|
| [SLV-01](./SLV-01.md) - Resolve đúng Bronze input cho Spark | 3 | Input staging | Core | P0 | 3h | Done |
| [SLV-02](./SLV-02.md) - Parse và chuẩn hóa USGS observation | 3 | USGS parser | Core | P0 | 5h | Done |
| [SLV-03](./SLV-03.md) - Parse và chuẩn hóa JMA fixed-width | 3 | JMA parser | Core | P0 | 6h | Done |
| [SLV-04](./SLV-04.md) - Tạo source key và lineage đa nguồn | 3 | Lineage | Core | P0 | 4h | Done |
| [SLV-05](./SLV-05.md) - Áp dụng validation và reject metrics | 3 | Quality | Core | P0 | 5h | Done |
| [SLV-06](./SLV-06.md) - Deduplicate và xử lý revision trong từng nguồn | 4 | Source dedup | Core | P0 | 5h | Done |
| [SLV-07](./SLV-07.md) - Liên kết observation và chọn canonical event | 4 | Entity resolution | Core | P0 | 6h | Done |
| [SLV-08](./SLV-08.md) - Ghi Silver Parquet theo source và thời gian | 3 | Silver storage | Core | P0 | 5h | Done |
| [SLV-09](./SLV-09.md) - Tích hợp và kiểm thử Silver đa nguồn | 4 | Integration QA | Core | P0 | 4h | Done |

## E - Gold & Serving

| Task | Tuần | Workstream | Scope | Priority | Effort | Trạng thái |
|---|---:|---|---|---|---:|---|
| [GLD-01](./GLD-01.md) - Xây canonical event, dimensions và bands | 4 | Analytics model | Core | P0 | 6h | Done |
| [GLD-02](./GLD-02.md) - Tạo aggregate phục vụ dashboard | 4 | Aggregates | Stretch | P2 | 4h | Done |
| [GLD-03](./GLD-03.md) - Ghi Gold Iceberg và commit snapshot | 4 | Iceberg publish | Core | P0 | 6h | Done |
| [GLD-04](./GLD-04.md) - Tạo Trino views và verification SQL | 4 | Trino verification | Core | P0 | 4h | Done |

## F - Điều phối

| Task | Tuần | Workstream | Scope | Priority | Effort | Trạng thái |
|---|---:|---|---|---|---:|---|
| [ORC-01](./ORC-01.md) - Hoàn thiện DAG ETL đến Gold theo contract | 4 | DAG skeleton | Core | P0 | 4h | Done |
| [ORC-02](./ORC-02.md) - Cấu hình lịch và readiness cho hai nguồn | 4 | Scheduling | Core | P1 | 4h | Done |
| [ORC-03](./ORC-03.md) - Implement backfill và reprocessing | 4 | Backfill | Core | P0 | 5h | Done |
| [ORC-04](./ORC-04.md) - Chuẩn hóa logging và run summary | 4 | Observability | Core | P1 | 4h | Done |
| [ORC-05](./ORC-05.md) - Chốt recovery, concurrency và tài nguyên | 4 | Recovery and resources | Core | P1 | 4h | Done |
| [ORC-06](./ORC-06.md) - Resolve affected months và dựng full-month Silver state | 5 | Full-month state resolution | Core | P0 | 8h | Done |
| [ORC-07](./ORC-07.md) - Kết nối real ETL adapters đến Gold Published | 5 | Real ETL adapter integration | Core | P0 | 8h | Done |

## G - ML Dataset

| Task | Tuần | Workstream | Scope | Priority | Effort | Trạng thái |
|---|---:|---|---|---|---:|---|
| [MLD-01](./MLD-01.md) - Pin Gold snapshot và tạo dataset manifest | 4 | Dataset identity | Core | P0 | 5h | Done |
| [MLD-02](./MLD-02.md) - Audit Gold và xác định magnitude of completeness | 4 | Input audit and completeness | Core | P0 | 7h | Done |
| [MLD-03](./MLD-03.md) - Chọn mainshock và tạo candidate windows | 4 | Mainshock and candidate windows | Core | P0 | 7h | Done |
| [MLD-04](./MLD-04.md) - Tạo và scale feature không-thời gian 4-D | 5 | Spacetime features | Core | P0 | 6h | Done |
| [MLD-05](./MLD-05.md) - Validate feature snapshot và export Parquet bundle | 5 | Feature validation and export | Core | P0 | 5h | Done |

## H - Experiment

| Task | Tuần | Workstream | Scope | Priority | Effort | Trạng thái |
|---|---:|---|---|---|---:|---|
| [EXP-01](./EXP-01.md) - Tạo Jupyter harness và chuẩn bị chuyển sang Colab | 5 | Jupyter-first harness | Core | P0 | 5h | Done |
| [EXP-02](./EXP-02.md) - Chạy Window, DBSCAN và HDBSCAN global | 5 | Baseline algorithms | Core | P0 | 7h | Done |
| [EXP-03](./EXP-03.md) - Xây HDBSCAN adaptive và giải quyết multi-sequence | 5 | Adaptive HDBSCAN | Core | P0 | 6h | Done |
| [EXP-04](./EXP-04.md) - Đánh giá quality, physical consistency và stability | 7 | Scientific evaluation | Core | P0 | 7h | Done |
| [EXP-05](./EXP-05.md) - Chạy out-of-period extension 2018-2023 | 7 | Out-of-period evaluation | Core | P0 | 5h | Done |
| [COL-01](./COL-01.md) - Khảo sát và giải thích pilot trên Colab | 7 | Colab pilot data inspection | Core | P1 | 3h | Done |
| [COL-02](./COL-02.md) - Sweep tham số baseline giới hạn trên pilot | 7 | Bounded baseline parameter sweep | Core | P1 | 4h | Done |
| [COL-03](./COL-03.md) - Metrics và trực quan hóa baseline pilot | 7 | Pilot baseline metrics and plots | Core | P1 | 4h | Done |
| [COL-04](./COL-04.md) - Kiểm thử biên, multi-sequence và rerun adaptive | 7 | Adaptive edge-case regression | Core | P1 | 3h | Done |

### Đánh giá tuần cuối

HoaiTam thực hiện theo thứ tự ngày 1–5. Đây là phần tổng hợp và đo bổ sung, không mở lại các task EXP đã nghiệm thu.

| Task | Tuần | Workstream | Scope | Priority | Effort | Trạng thái |
|---|---:|---|---|---|---:|---|
| [EVAL-01](./EVAL-01.md) - Chốt bảng dữ liệu và kiểm tra nhãn tham chiếu | 11 | Dataset & labels | Core | P1 | 2h | Done |
| [EVAL-02](./EVAL-02.md) - So sánh bốn phương pháp trên hai tập chính thức | 11 | Model comparison | Core | P1 | 3h | Done |
| [EVAL-03](./EVAL-03.md) - Đối chiếu kết quả với Chu & Beroza (2022) | 11 | Paper comparison | Core | P1 | 3h | Done |
| [EVAL-04](./EVAL-04.md) - Trực quan hóa cụm và kết quả ngoài kỳ | 11 | Experiment figures | Core | P1 | 3h | Done |
| [EVAL-05](./EVAL-05.md) - Chốt ma trận nhầm lẫn, F1 và phần đo bổ sung | 11 | Final measurements | Core | P1 | 4h | Done |

## I - ML Integration

| Task | Tuần | Workstream | Scope | Priority | Effort | Trạng thái |
|---|---:|---|---|---|---:|---|
| [MLI-01](./MLI-01.md) - Khóa result bundle và experiment lifecycle | 4 | Result bundle contract | Core | P0 | 5h | Done |
| [MLI-02](./MLI-02.md) - Tạo Airflow DAG build ML dataset | 5 | Dataset build orchestration | Core | P0 | 5h | Done |
| [MLI-03](./MLI-03.md) - Validate/import kết quả và commit bảng ML Iceberg | 5 | Result import and Iceberg publish | Core | P0 | 7h | Done |
| [MLI-04](./MLI-04.md) - Tạo Trino views và static report cho experiment | 8 | ML serving and report | Core | P0 | 4h | Done |
| [MLQ-01](./MLQ-01.md) - Chạy E2E Gold snapshot đến ML report | 8 | ML end-to-end QA | Core | P0 | 6h | Done |

## J - Power BI tùy chọn

| Task | Tuần | Workstream | Scope | Priority | Effort | Trạng thái |
|---|---:|---|---|---|---:|---|
| [BI-01](./BI-01.md) - Tạo kết nối Trino và Power Query | 7 | Connectivity | Stretch | P2 | 4h | Done |
| [BI-02](./BI-02.md) - Tạo semantic model và KPI measures | 8 | Semantic model | Stretch | P2 | 5h | Done |
| [BI-03](./BI-03.md) - Xây trang Tổng quan | 8 | Overview dashboard | Stretch | P2 | 5h | Done |
| [BI-04](./BI-04.md) - Xây trang Không gian và Độ sâu - Độ lớn | 8 | Detail dashboards | Stretch | P2 | 5h | Done |
| [BI-05](./BI-05.md) - Thiết lập refresh và đối soát BI | 8 | Refresh and reconciliation | Stretch | P2 | 5h | Done |

## K - QA & Release

| Task | Tuần | Workstream | Scope | Priority | Effort | Trạng thái |
|---|---:|---|---|---|---:|---|
| [DOC-01](./DOC-01.md) - Cập nhật tài liệu theo từng block | 5 | Documentation | Core | P0 | 4h | Done |
| [DEMO-01](./DEMO-01.md) - Chuẩn bị dữ liệu và kịch bản demo | 8 | Demo | Core | P0 | 4h | In Progress |
| [DEMO-02](./DEMO-02.md) - Rehearsal và tạo release candidate | 8 | Release | Core | P0 | 6h | In Progress |
| [OPS-01](./OPS-01.md) - Smoke test backup và restore metadata | 6 | Backup and restore | Stretch | P2 | 4h | Done |
| [QA-01](./QA-01.md) - Chạy E2E daily đa nguồn | 5 | E2E | Core | P0 | 5h | Done |
| [QA-02](./QA-02.md) - Test rerun, duplicate và late revision | 5 | Idempotency | Core | P0 | 5h | Done |
| [QA-03](./QA-03.md) - Kiểm thử JMA historical backfill | 5 | Historical backfill | Core | P0 | 5h | Done |
| [QA-04](./QA-04.md) - Test failure và recovery theo tầng | 5 | Failure recovery | Core | P0 | 4h | Done |
| [QA-05](./QA-05.md) - Profile dữ liệu lịch sử và tài nguyên local | 8 | Performance | Stretch | P2 | 4h | Done |
| [SEC-01](./SEC-01.md) - Review secret và bề mặt truy cập | 4 | Security | Core | P1 | 4h | Done |
