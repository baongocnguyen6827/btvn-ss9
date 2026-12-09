# BÁO CÁO PHÂN TÍCH MẠNG LƯỚI VẬN HÀNH & NHẬN DIỆN ĐIỂM NGHẼN HUB
**Đơn vị:** Bộ phận Phân tích Mạng lưới (Network Analytics) – Công ty Cổ phần Giao Hàng Nhanh J&T Express Việt Nam  
**Ngày lập báo cáo:** 09/12/2026  
**Môi trường thực thi:** Python 3.11.9 Deterministic Sandbox (`pandas 3.1.1`) – Mã nguồn: `jtexpress_network_analytics.py`  
**Dữ liệu đầu vào:** `jtexpress_waybills_day1.csv` (450 dòng × 17 cột), `jtexpress_hubs_master.csv` (20 dòng × 6 cột), `jtexpress_tariffs.csv` (15 dòng × 10 cột)

---

## 1. Khảo sát Cấu trúc & Kiểm định Chất lượng Dữ liệu Đầu vào (Nhiệm vụ 1)

### 1.1. Khảo sát cấu trúc 3 bảng nguồn & đối chiếu `DATA_DICTIONARY.md`

| Tệp dữ liệu | Kích thước | Giá trị Null/NaN | Khóa chính & Tính duy nhất | Đối chiếu schema với `DATA_DICTIONARY.md` |
| :--- | :---: | :---: | :--- | :--- |
| **`jtexpress_waybills_day1.csv`** | **450 dòng × 17 cột** | `0` | `Waybill_Number` (450/450 duy nhất) | Đủ 100% trường bắt buộc (`Origin_Hub`, `Destination_Hub`, `Service_Type`, `Weight_Kg`, `COD_Amount`, `Shipping_Fee`, `Transit_Time_Hours`, `SLA_Hours`, `SLA_Compliance`, `Anomaly_Flag`), bổ sung thêm các cột đồng nghĩa/đối soát (`COD_Amount_VND`, `Quoted_Freight_VND`, `Calculated_Standard_Freight_VND`, `Freight_Discrepancy_VND`, `Processing_Hours`, `Delivery_Status`). |
| **`jtexpress_hubs_master.csv`** | **20 dòng × 6 cột** | `0` | `Hub_ID` (20/20 duy nhất) | Khớp 100% 6/6 cột (`Hub_ID`, `Hub_Name`, `Province`, `Region`, `Capacity_Parcels_Day`, `Hub_Type`). |
| **`jtexpress_tariffs.csv`** | **15 dòng × 10 cột** | `0` | `Service_Code` (15/15 duy nhất) | Đủ 100% trường biểu cước (`Service_Code`, `Service_Name`, `Zone_Type`, `Base_Weight_Kg`, `Base_Price`, `Next_500g_Price`, `SLA_Hours`) kèm `Min_Weight_Kg`, `Base_Price_VND`, `Next_500g_Price_VND`. |

### 1.2. Bảng đối soát Control Totals & Kích hoạt Cầu chì Ngắt mạch (Circuit Breaker)

Toàn bộ kết quả chạy Python Sandbox khớp **100%** với bộ Chỉ số đối soát chuẩn (Control Totals):

| Chỉ tiêu kiểm định (Control Total) | Giá trị chuẩn yêu cầu | Kết quả Sandbox thực tế | Trạng thái & Hành động hệ thống |
| :--- | :---: | :---: | :--- |
| **Tổng số vận đơn đầu vào** | 450 dòng | **450 dòng** | Khớp 100% |
| **Lỗi trọng lượng (`Weight_Kg <= 0`)** | — | **14 đơn** (3,11%) | `JT_WB_30001`–`JT_WB_30014` (`0.0`, `-0.5`, `-1.2` kg) |
| **Lỗi mã đích mồ côi (`Destination_Hub` không tồn tại)** | — | **10 đơn** (2,22%) | `JT_WB_30015`–`JT_WB_30024` (mã rác `HUB_UNKNOWN_99`) |
| **Lỗi mã gửi / mã dịch vụ mồ côi** | 0 / 0 | **0 / 0** | Toàn vẹn 100% |
| **Tổng vi phạm nghiêm trọng (Tỷ lệ lỗi)** | 24 / 450 (**5,33%**) | **24 / 450 (5,33%)** | **Vượt ngưỡng 4,0% $\rightarrow$ `HALTED_BY_CIRCUIT_BREAKER`** |
| **Tệp cách ly dữ liệu lỗi (Quarantine)** | 24 đơn | **24 đơn** | Đã xuất `datasets/jtexpress_waybills_quarantine.csv` (kèm cột `Quarantine_Reason`) |
| **Tập vận đơn hợp lệ chuyển phân tích mạng lưới** | 426 đơn | **426 đơn** | Đã xuất `datasets/jtexpress_waybills_cleaned.csv` |
| **Tổng `Shipping_Fee` trên 426 đơn hợp lệ** | **25.991.500 VNĐ** | **25.991.500 VNĐ** | Khớp 100% (cước bị treo ở 24 đơn lỗi: 1.392.000 VNĐ) |
| **Tỷ lệ đạt chuẩn SLA (`ON_TIME`) toàn tập 450 đơn** | **67,33%** | **67,33%** (303 / 450) | Khớp 100% (trên tập sạch 426 đơn: **67,14%**, tức 286 / 426) |

- **Ghi nhận Nhật ký Circuit Breaker (`datasets/jtexpress_pipeline_execution_log.csv`):**
  - `Run_ID`: `RUN_NA_001_NETWORK_AUDIT_CB` | `Records_Received`: `450` | `Records_Merged_Success`: `0` | `Records_Error`: `24` | `Error_Rate_Pct`: `5.33%` | `Status`: `HALTED_BY_CIRCUIT_BREAKER`.

---

## 2. Phân tích Mạng lưới Trọng tâm & Nhận diện 2 Hub Điểm nghẽn (Nhiệm vụ 2)

### 2.1. Kiểm chứng Ghép nối Đa chiều & Chống Fan-out Trap

Áp dụng 3 phép `LEFT JOIN` liên tiếp với ràng buộc `validate="many_to_one"` trên tập hợp lệ **426 vận đơn**:
1. **JOIN 1 (`Origin_Hub == Hub_ID`):** Bổ sung `Origin_Hub_Name`, `Origin_Province`, `Origin_Region`, `Origin_Capacity`.
2. **JOIN 2 (`Destination_Hub == Hub_ID`):** Bổ sung `Dest_Hub_Name`, `Dest_Province`, `Dest_Region`, `Dest_Capacity`.
3. **JOIN 3 (`Service_Type == Service_Code`):** Đối chiếu `Tariff_SLA_Hours` (72 giờ) và tính lại cước phí chuẩn (`Recalc_Standard_Freight_VND`).

| Bước kiểm chứng | Số dòng | Tổng `Shipping_Fee` (VNĐ) | Khớp `SLA_Hours` | Khớp công thức cước chuẩn | Giá trị Null sau JOIN |
| :--- | :---: | :---: | :---: | :---: | :---: |
| Trước JOIN (`jtexpress_waybills_cleaned.csv`) | **426** | **25.991.500** | — | — | 0 |
| Sau JOIN 1 (Origin Hub) | **426** | **25.991.500** | — | — | 0 |
| Sau JOIN 2 (Destination Hub) | **426** | **25.991.500** | — | — | 0 |
| Sau JOIN 3 (Tariffs) | **426** | **25.991.500** | **426 / 426 (100%)** | **426 / 426 (100%)** | **0** |

> **Kết luận chống Fan-out:** Không phát sinh bất kỳ dòng nhân bản nào (`426 -> 426`), chênh lệch tổng `Shipping_Fee` = **0 VNĐ**.

---

### 2.2. Bảng Tổng hợp Hiệu suất Toàn bộ 20 Trung tâm Khai thác (`Hub_ID`)

*(Xếp hạng theo Tỷ lệ trễ SLA tổng hợp 2 chiều giảm dần; `Total_Touchpoints = Origin_Orders + Dest_Orders`; `Mật độ tải mẫu = Total_Touchpoints / (Capacity / 10.000)`)*

| Hạng | `Hub_ID` | Tên Trung tâm Khai thác | Vùng | Công suất (kiện/ngày) | Đơn gửi (Origin) | Trễ chiều gửi (%) | Đơn nhận (Dest) | Trễ chiều nhận (%) | Tổng lượt xử lý | `Transit_Time` TB (giờ) | Tổng lượt trễ SLA | **Tỷ lệ trễ SLA tổng hợp (%)** | Mật độ tải mẫu (/10k CS) |
| :-: | :--- | :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **1** | **`HUB_SUB_12`** | **Hub Trung Chuyen 12** | Lien Vung | **50.000** | 13 | 30,77% | **29** | **55,17%** | 42 | **65,60** | **20** | **47,62%** | **8,40** |
| **2** | **`HUB_HN_02`** | **Transit Hub Ha Noi Gia Lam** | Mien Bac | **120.000** | **14** | **50,00%** | **14** | **42,86%** | 28 | **66,35** | **13** | **46,43%** | **2,33** |
| 3 | `HUB_DN_01` | Mega Hub Da Nang Hoa Cam | Mien Trung | 160.000 | 22 | 40,91% | 8 | 37,50% | 30 | 65,13 | 12 | 40,00% | 1,88 |
| 4 | `HUB_SUB_15` | Hub Trung Chuyen 15 | Lien Vung | 50.000 | 24 | 45,83% | 22 | 31,82% | 46 | 66,63 | 18 | 39,13% | 9,20 |
| 5 | `HUB_HP_01` | Hub Hai Phong An Duong | Mien Bac | 80.000 | 27 | 37,04% | 22 | 36,36% | 49 | 66,78 | 18 | 36,73% | 6,12 |
| 6 | `HUB_SUB_11` | Hub Trung Chuyen 11 | Lien Vung | 50.000 | 22 | 31,82% | 20 | 40,00% | 42 | 63,77 | 15 | 35,71% | 8,40 |
| 7 | `HUB_HCM_02` | Transit Hub TP.HCM Tan Binh | Mien Nam | 180.000 | 17 | 41,18% | 26 | 30,77% | 43 | 64,24 | 15 | 34,88% | 2,39 |
| 8 | `HUB_SUB_20` | Hub Trung Chuyen 20 | Lien Vung | 50.000 | 25 | 40,00% | 22 | 27,27% | 47 | 63,65 | 16 | 34,04% | 9,40 |
| 9 | `HUB_CT_01` | Hub Can Tho Tra Noc | Mien Tay | 95.000 | 14 | 14,29% | 22 | 45,45% | 36 | 64,69 | 12 | 33,33% | 3,79 |
| 10 | `HUB_HN_01` | Mega Hub Ha Noi Me Linh | Mien Bac | 250.000 | 14 | 35,71% | 36 | 30,56% | 50 | 64,44 | 16 | 32,00% | 2,00 |
| 11 | `HUB_HUE_01` | Hub Thua Thien Hue Huong Thuy | Mien Trung | 60.000 | 22 | 31,82% | 22 | 31,82% | 44 | 63,22 | 14 | 31,82% | 7,33 |
| 12 | `HUB_DL_01` | Hub Dak Lak Buon Ma Thuot | Tay Nguyen | 70.000 | 28 | 35,71% | 23 | 26,09% | 51 | 63,76 | 16 | 31,37% | 7,29 |
| 13 | `HUB_SUB_16` | Hub Trung Chuyen 16 | Lien Vung | 50.000 | 26 | 26,92% | 25 | 36,00% | 51 | 63,58 | 16 | 31,37% | 10,20 |
| 14 | `HUB_SUB_18` | Hub Trung Chuyen 18 | Lien Vung | 50.000 | 23 | 21,74% | 19 | 42,11% | 42 | 63,50 | 13 | 30,95% | 8,40 |
| 15 | `HUB_SUB_19` | Hub Trung Chuyen 19 | Lien Vung | 50.000 | 20 | 25,00% | 19 | 36,84% | 39 | 64,40 | 12 | 30,77% | 7,80 |
| 16 | `HUB_HCM_01` | Mega Hub TP.HCM Cu Chi | Mien Nam | 320.000 | 21 | 28,57% | 28 | 32,14% | 49 | 61,84 | 15 | 30,61% | 1,53 |
| 17 | `HUB_SUB_13` | Hub Trung Chuyen 13 | Lien Vung | 50.000 | 20 | 25,00% | 17 | 29,41% | 37 | 62,30 | 10 | 27,03% | 7,40 |
| 18 | `HUB_BD_01` | Hub Binh Duong Song Than | Mien Nam | 140.000 | 20 | 35,00% | 18 | 16,67% | 38 | 64,18 | 10 | 26,32% | 2,71 |
| 19 | `HUB_SUB_14` | Hub Trung Chuyen 14 | Lien Vung | 50.000 | 25 | 24,00% | 14 | 28,57% | 39 | 60,71 | 10 | 25,64% | 7,80 |
| 20 | `HUB_SUB_17` | Hub Trung Chuyen 17 | Lien Vung | 50.000 | 29 | 17,24% | 20 | 20,00% | 49 | 57,92 | 9 | 18,37% | 9,80 |
| **Tổng** | **20 Hubs** | **Đối soát Control Total** | **6 Vùng** | **1.975.000** | **426** | **32,86%** | **426** | **32,86%** | **852** | **63,76** | **280** | **32,86%** | — |

**Kiểm tra Đối soát Tổng (Control Total Parity trên bảng tổng hợp Hub):**
- Tổng đơn chiều gửi (`Sum(Origin_Orders)`) = **426 đơn** | Tổng cước chiều gửi (`Sum(Origin_Shipping_Fee)`) = **25.991.500 VNĐ** (Khớp 100%).
- Tổng đơn chiều nhận (`Sum(Dest_Orders)`) = **426 đơn** | Tổng cước chiều nhận (`Sum(Dest_Shipping_Fee)`) = **25.991.500 VNĐ** (Khớp 100%).
- Tổng lượt xử lý 2 chiều (`Sum(Total_Touchpoints)`) = **852 lượt** (= 2 × 426 đơn; Khớp 100%).

---

### 2.3. Chân dung 2 Hub Điểm nghẽn Chính (Top 2 Bottleneck Hubs)

1. **Điểm nghẽn #1: `HUB_SUB_12` (Hub Trung Chuyển 12 – Vùng Vệ Tinh / Liên Vùng)**
   - **Tỷ lệ trễ SLA tổng hợp:** **47,62%** (**20 / 42** lượt trễ hạn — **cao nhất toàn mạng lưới**, cao hơn trung bình mạng 32,86% tới **+14,76 điểm %**).
   - **Đặc trưng nghẽn 1 chiều cực đoan (Inbound Congestion):** Lượng hàng đổ về chiều nhận là **29 đơn** (gấp **2,23 lần** chiều gửi đi là 13 đơn), khiến tỷ lệ trễ chiều nhận vọt lên **55,17%** (**16 / 29 đơn** trễ hạn — **đứng số 1 toàn hệ thống**), thời gian TB chiều nhận **66,34 giờ** (tổng cước chiều nhận **1.729.000 VNĐ**). Các tuyến đổ về nghẽn 100% gồm `HUB_HN_01 → HUB_SUB_12` (TB 82,60 giờ) và `HUB_SUB_17 → HUB_SUB_12` (TB 82,10 giờ).
   - **Áp lực công suất:** Công suất thiết kế chỉ thuộc nhóm thấp nhất mạng lưới (**50.000 kiện/ngày**), mật độ tải mẫu lên tới **8,40 lượt / 10.000 công suất** (cao gấp **3,93 lần** mức bình quân nhóm Mega Hub là **2,14**).

2. **Điểm nghẽn #2: `HUB_HN_02` (Transit Hub Hà Nội Gia Lâm – Miền Bắc)**
   - **Tỷ lệ trễ SLA tổng hợp:** **46,43%** (**13 / 28** lượt trễ hạn — **cao thứ 2 toàn mạng lưới**, vượt chuẩn trung bình mạng **+13,57 điểm %**).
   - **Đặc trưng nghẽn kép cả 2 chiều (Bidirectional Bottleneck):**
     - Chiều gửi (`Origin_Hub`): Tỷ lệ trễ **50,00%** (**7 / 14 đơn** — **cao nhất toàn mạng lưới ở chiều gửi**), TB **65,71 giờ**.
     - Chiều nhận (`Destination_Hub`): Tỷ lệ trễ **42,86%** (**6 / 14 đơn** — **cao thứ 3 toàn mạng ở chiều nhận**), thời gian trung chuyển TB chiều nhận **66,99 giờ** (**lâu nhất toàn hệ thống ở chiều nhận**).
   - **Nghịch lý công suất (Capacity Paradox):** Dù có công suất lớn **120.000 kiện/ngày** (mật độ tải mẫu chỉ **2,33 lượt / 10.000 công suất**), hiệu suất SLA vẫn tụt xuống nhóm bét bảng — khẳng định điểm nghẽn đến từ **tổ chức ca kíp, giờ cắt tải (cut-off) hoặc điều phối xe trung chuyển nội/liên tỉnh Miền Bắc** chứ không phải thiếu diện tích kho.

*(Nhóm Hub cần theo dõi sát cấp độ 2: `HUB_SUB_15` trễ chiều gửi 45,83% với TB 69,29 giờ – dài nhất chiều gửi; `HUB_CT_01` trễ chiều nhận 45,45%; `HUB_DN_01` trễ tổng hợp 40,00%.)*

---

## 3. Nhận định Kinh doanh Định lượng & Khuyến nghị Hành động (Nhiệm vụ 3)

### 3.1. Các phát hiện định lượng cốt lõi (Quantitative Insights)

#### Phát hiện 1: Hai cơ chế nghẽn SLA hoàn toàn đối lập — Quá tải cục bộ tại Hub vệ tinh công suất thấp (`HUB_SUB_12`) và Nghịch lý vận hành tại Transit Hub lớn (`HUB_HN_02`)
Phân tích phân tầng theo `Capacity_Parcels_Day` và tương quan trên 20 Hub cho thấy:

| Phân tầng Công suất Hub | Số Hub | Tổng công suất (kiện/ngày) | Tổng lượt xử lý | Mật độ tải mẫu TB (/10k CS) | Thời gian TB (giờ) | **Tỷ lệ trễ SLA trọng số (%)** |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **Tier 1: Mega/Major Hub ($\ge 120$k/ngày)** | 6 | 1.170.000 | 238 | **2,14** | 64,36 | **34,03%** |
| **Tier 2: Regional Hub (60k–95k/ngày)** | 4 | 305.000 | 180 | **6,13** | 64,61 | **33,33%** |
| **Tier 3: Satellite Sub-Hub (50k/ngày)** | 10 | 500.000 | 434 | **8,68** | 63,21 | **32,03%** |

- **Bằng chứng thống kê:** Hệ số tương quan Pearson giữa `Capacity_Parcels_Day` và tỷ lệ trễ SLA tổng hợp gần như bằng 0 (**$r = 0,0395$**), giữa mật độ tải/công suất và tỷ lệ trễ SLA là **$r = -0,2062$**, trong khi tương quan giữa thời gian trung chuyển TB và tỷ lệ trễ SLA cực mạnh (**$r = +0,8206$**).
- **Ý nghĩa quản trị:** Đầu tư mở rộng diện tích kho đồng loạt sẽ **lãng phí vốn** vì nhóm Mega/Major Hub ($\ge 120$k/ngày) dù mật độ tải thấp hơn **4 lần** nhóm vệ tinh (`2,14` vs `8,68`) vẫn có tỷ lệ trễ SLA cao nhất (**34,03%**). Trong khi đó, tại nhóm vệ tinh 50k/ngày, tình trạng trễ SLA chỉ bùng phát khi xảy ra **lệch pha chiều đến/đi** như `HUB_SUB_12` (29 đơn đến vs 13 đơn đi $\rightarrow$ trễ chiều nhận **55,17%**).

#### Phát hiện 2: Tỷ lệ lỗi dữ liệu đầu vào 5,33% kích hoạt Circuit Breaker, gắn liền với lỗ hổng kiểm soát nhập liệu tại bưu cục & rò rỉ cước phí -180.000 VNĐ/ngày
- **Khủng hoảng dữ liệu nguồn (5,33% > ngưỡng 4,0%):** 24/450 vận đơn vi phạm nghiêm trọng làm treo **1.392.000 VNĐ** cước và **7.240.000 VNĐ** COD. Dữ liệu chỉ rõ nguồn phát sinh lỗi tập trung cao tại một số Hub gửi: **Top 3 Hub phát sinh lỗi nhiều nhất** gồm `HUB_SUB_11` (**4 lỗi**: 3 mã đích `HUB_UNKNOWN_99` + 1 cân nặng `<= 0`), `HUB_HUE_01` (**3 lỗi** cân nặng `<= 0`) và `HUB_HCM_02` (**3 lỗi** cân nặng `<= 0`) — chiếm **41,7% (10/24)** tổng lỗi toàn hệ thống. Đáng chú ý, cả 2 Hub điểm nghẽn SLA là `HUB_SUB_12` (2 lỗi cân nặng) và `HUB_HN_02` (2 lỗi `HUB_UNKNOWN_99`) đều nằm trong nhóm phát sinh lỗi đầu vào.
- **Rò rỉ cước phí & rủi ro hoàn COD trên tập sạch 426 đơn:** Có **12 vận đơn `TARIFF_UNDERCHARGED`** (`JT_WB_30025`–`JT_WB_30036`) bị tính thiếu đồng nhất **-15.000 VNĐ/đơn** (tổng **-180.000 VNĐ**, bằng **-0,69%** tổng cước chuẩn **26.171.500 VNĐ**), cùng **25 đơn `DELIVERY_FAILED`** (5,87%) đang giữ **7.980.000 VNĐ** COD.

---

### 3.2. Đề xuất Khuyến nghị Hành động cho Ban Quản lý J&T Express Việt Nam

#### Khuyến nghị 1: Tái điều phối luồng hàng chiều nhận cho `HUB_SUB_12` & Tái cấu trúc giờ cắt tải (Cut-off) tại `HUB_HN_02`
- **Đối tượng áp dụng:** `HUB_SUB_12` (Liên Vùng, 50k/ngày), `HUB_HN_02` (Hà Nội Gia Lâm, 120k/ngày) và các tuyến nghẽn 100% (`HUB_HN_01 → HUB_SUB_12`, `HUB_SUB_17 → HUB_SUB_12`, `HUB_SUB_16 → HUB_CT_01`, `HUB_DL_01 → HUB_HN_01`).
- **Giải pháp thực thi:**
  1. **Tại `HUB_SUB_12` (giải quyết lệch pha Inbound 29 vs 13):** Áp dụng cơ chế chia tải tự động (Dynamic Overflow Routing) — khi sản lượng chiều nhận vượt **75%** công suất thiết kế (37.500 kiện/ngày), tự động chuyển hướng 25–30% bưu kiện từ trục `HUB_HN_01` và `HUB_SUB_17` sang các Hub vệ tinh lân cận đang dư hiệu suất như `HUB_SUB_17` (tỷ lệ trễ chỉ **18,37%**, TB 57,92 giờ) hoặc `HUB_SUB_14` (**25,64%**, TB 60,71 giờ).
  2. **Tại `HUB_HN_02` (giải quyết nghẽn quy trình dù thừa công suất):** Kiểm toán ngay thời gian dừng chờ (dwell time) giữa 2 ca phân loại đêm, dịch chuyển khung giờ xuất xe (linehaul dispatch) sớm hơn 3–4 giờ và san tải một phần đơn tuyến Miền Bắc sang `HUB_HN_01` (Mega Hub Mê Linh – công suất 250k/ngày, mật độ tải mẫu chỉ `2,00`, tỷ lệ trễ chiều nhận chỉ **30,56%** so với 42,86% của `HUB_HN_02`).
- **KPI theo dõi (30–60 ngày):**
  - Giảm tỷ lệ trễ SLA chiều nhận `HUB_SUB_12` từ **55,17% $\rightarrow$ < 25%**.
  - Giảm tỷ lệ trễ SLA tổng hợp `HUB_HN_02` từ **46,43% $\rightarrow$ < 25%** và kéo `Transit_Time` TB từ **66,35 giờ $\rightarrow$ < 60 giờ**.
  - Nâng tỷ lệ `SLA_Compliance == 'ON_TIME'` toàn mạng lưới từ **67,33% $\rightarrow$ $\ge$ 85,0%**.

#### Khuyến nghị 2: Thiết lập Cổng kiểm soát dữ liệu tại điểm tạo đơn (Front-end Hard Validation) kết hợp Tự động hóa Circuit Breaker & Kiểm toán biểu cước hàng đêm
- **Đối tượng áp dụng:** Toàn bộ 20 bưu cục (ưu tiên kiểm tra hiện trường ngay trong tuần tại `HUB_SUB_11`, `HUB_HUE_01`, `HUB_HCM_02`, `HUB_SUB_12`, `HUB_HN_02`) và Hệ thống tính cước OMS/Billing.
- **Giải pháp thực thi:**
  1. **Chặn lỗi ngay tại nguồn (Shift-Left Data Quality):** Bắt buộc ràng buộc cứng trên máy quét/App bưu cục: chặn phát hành vận đơn nếu `Weight_Kg <= 0` (yêu cầu hiệu chuẩn lại cân điện tử tự động đầu ca) và khóa danh sách chọn `Destination_Hub` theo bảng chuẩn `jtexpress_hubs_master` để loại bỏ hoàn toàn mã mồ côi `HUB_UNKNOWN_99`.
  2. **Vận hành Pipeline tự động mỗi đêm (`02:00 AM`):** Giữ ngưỡng **Circuit Breaker = 4,0%** (tiến tới siết xuống **< 1,5%** sau 30 ngày), tự động tách tệp `jtexpress_waybills_quarantine.csv` gửi cảnh báo kèm danh sách `Origin_Hub` phát sinh lỗi cho Trưởng vùng xử lý trước 08:30 AM.
  3. **Vá lỗi trừ thiếu cố định -15.000 VNĐ/đơn:** Bộ phận IT Billing rà soát ngay 12 mã `JT_WB_30025`–`JT_WB_30036` (tập trung ở `TF_LIEN_VUNG` và `TF_SPECIAL_10`) để tắt cấu hình chiết khấu trùng lặp gây thất thoát 0,69% doanh thu cước.
- **KPI theo dõi (30 ngày):**
  - Đưa tỷ lệ lỗi nghiêm trọng đầu vào từ **5,33% $\rightarrow$ < 1,0%** (`0` sự cố kích hoạt Circuit Breaker/tháng).
  - Đưa số đơn `ORPHAN_DESTINATION_HUB` và `INVALID_WEIGHT_LE_ZERO` về **0 đơn/ngày**.
  - Đưa tỷ lệ thất thoát `TARIFF_UNDERCHARGED` từ **0,69% (12 đơn) $\rightarrow$ 0,00%**.
