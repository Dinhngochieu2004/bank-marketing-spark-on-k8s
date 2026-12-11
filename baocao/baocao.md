---
meta:
  loai_bao_cao: BÁO CÁO BÀI TẬP LỚN
  hoc_phan: Phân tích dữ liệu lớn
  de_tai: Dự đoán khách hàng đăng ký tiền gửi ngân hàng
  thanh_vien:
    - {ten: "……", msv: "……"}
  nhom: "……"
  lop: "……"
  khoa: "……"
  gvhd: "……"
  nam: 2025
ke_hoach:
  - {tuan: 1, nguoi: "……", noi_dung: "Khảo sát bộ dữ liệu UCI Bank Marketing, xác định bài toán, viết Chương 1", phuong_phap: "Đọc tài liệu UCI, nghiên cứu bài báo gốc Moro et al. (2014)"}
  - {tuan: 2, nguoi: "……", noi_dung: "Nghiên cứu cơ sở lý thuyết: Spark, MLlib, Kubernetes, viết Chương 2", phuong_phap: "Tra cứu tài liệu chính thức Apache Spark, Kubernetes docs"}
  - {tuan: "3-4", nguoi: "……", noi_dung: "Cài đặt pipeline ML trên Google Colab, triển khai trên Kubernetes, viết Chương 3", phuong_phap: "PySpark 4.0.2, Minikube, Docker, Helm"}
  - {tuan: 5, nguoi: "……", noi_dung: "Phân tích kết quả, so sánh mô hình, hoàn thiện Chương 4 và báo cáo", phuong_phap: "Đánh giá AUC-ROC, AUC-PR, F1-Score, so sánh 3 mô hình"}
---

# Lời nói đầu

Trong bối cảnh cạnh tranh ngày càng gay gắt giữa các tổ chức tài chính, việc tối ưu hóa chiến dịch tiếp thị qua điện thoại (telemarketing) là nhu cầu cấp thiết. Thay vì gọi điện cho toàn bộ danh sách khách hàng, ngân hàng cần xác định trước nhóm khách hàng có khả năng đăng ký tiền gửi có kỳ hạn cao nhất để tập trung nguồn lực hiệu quả.

Đề tài "Dự đoán khách hàng đăng ký tiền gửi ngân hàng" ứng dụng các thuật toán học máy trên nền tảng Apache Spark, kết hợp triển khai trên cụm Kubernetes nhằm giải quyết bài toán phân loại nhị phân này. Mục tiêu là xây dựng một hệ thống có khả năng mở rộng, xử lý dữ liệu lớn và tái sử dụng mô hình trong thực tế.

Báo cáo gồm bốn chương. Chương 1 giới thiệu tổng quan bài toán và dữ liệu. Chương 2 trình bày cơ sở lý thuyết về các thuật toán và công nghệ được sử dụng. Chương 3 mô tả chi tiết phương pháp thực hiện, từ tiền xử lý dữ liệu đến triển khai trên Kubernetes. Chương 4 phân tích kết quả thực nghiệm và đánh giá hiệu năng các mô hình.

# Lời cảm ơn

Nhóm xin chân thành cảm ơn Trường Công nghệ Thông tin và Truyền thông, Trường Đại học Công nghiệp Hà Nội đã tạo điều kiện học tập và nghiên cứu trong suốt học phần.

Nhóm đặc biệt cảm ơn giảng viên hướng dẫn đã định hướng phương pháp tiếp cận bài toán, góp ý về cách xử lý dữ liệu mất cân bằng và cách triển khai mô hình trên hạ tầng Kubernetes.

Trong quá trình thực hiện, báo cáo không tránh khỏi những thiếu sót. Nhóm rất mong nhận được ý kiến đóng góp từ thầy cô và bạn đọc để hoàn thiện hơn.

……

# Tổng quan bài toán

Chương này giới thiệu bối cảnh bài toán dự đoán khách hàng đăng ký tiền gửi ngân hàng, mô tả bộ dữ liệu được sử dụng, xác định mục tiêu và phạm vi nghiên cứu.

## Giới thiệu chung

Các ngân hàng thường xuyên triển khai chiến dịch tiếp thị qua điện thoại (telemarketing) để mời khách hàng đăng ký sản phẩm tiền gửi có kỳ hạn (term deposit). Tuy nhiên, việc gọi điện cho toàn bộ danh sách khách hàng tiêu tốn nhiều nhân lực và chi phí, trong khi tỷ lệ thành công thường rất thấp. Theo dữ liệu thực tế từ một ngân hàng Bồ Đào Nha, chỉ khoảng 11,27% khách hàng đồng ý đăng ký sau khi được liên hệ [1].

Bài toán đặt ra là: dựa trên thông tin nhân khẩu học, tài chính và lịch sử liên hệ của khách hàng, liệu có thể dự đoán trước ai sẽ đăng ký tiền gửi hay không. Nếu dự đoán chính xác, ngân hàng có thể tập trung gọi cho nhóm khách hàng tiềm năng, giảm chi phí vận hành và tăng tỷ lệ chuyển đổi.

## Phát biểu bài toán

Gọi $x_i$ là vectơ đặc trưng của khách hàng thứ i, bao gồm các thông tin có trước khi thực hiện cuộc gọi. Bài toán phân loại nhị phân cần xây dựng hàm dự đoán:

$$ \hat{y}_i = f(x_i), \quad \hat{y}_i \in \{0, 1\} $$ {#eq:baitoan}

trong đó $\hat{y}_i = 1$ nghĩa là khách hàng được dự đoán sẽ đăng ký tiền gửi, $\hat{y}_i = 0$ nghĩa là không. Đầu vào và đầu ra được tóm tắt trong @tbl:dauvao.

Bảng: Đầu vào và đầu ra của bài toán {#tbl:dauvao widths=4,12}
| Thành phần | Nội dung |
|---|---|
| Đầu vào | Thông tin nhân khẩu học (tuổi, nghề nghiệp, học vấn, hôn nhân), thông tin tài chính (vỡ nợ, vay nhà, vay tiêu dùng), lịch sử liên hệ chiến dịch, các chỉ số kinh tế vĩ mô |
| Đầu ra | Khách hàng có đăng ký tiền gửi có kỳ hạn hay không (yes/no) |
| Dữ liệu | 41.188 bản ghi, 20 đặc trưng đầu vào (đã loại bỏ duration) |

## Mô tả bộ dữ liệu

Bộ dữ liệu Bank Marketing được thu thập từ chiến dịch tiếp thị qua điện thoại của một ngân hàng Bồ Đào Nha trong giai đoạn tháng 5/2008 đến tháng 11/2010, được công bố trên kho dữ liệu UCI Machine Learning Repository [1]. File `bank-additional-full.csv` chứa 41.188 bản ghi với 21 cột, phân cách bằng dấu chấm phẩy. @tbl:thuoctinh mô tả các thuộc tính chính.

Bảng: Mô tả các thuộc tính trong bộ dữ liệu {#tbl:thuoctinh widths=4,3,9}
| Thuộc tính | Kiểu | Mô tả |
|---|---|---|
| age | Số | Tuổi của khách hàng |
| job | Phân loại | Nghề nghiệp (12 giá trị: admin., blue-collar, technician, ...) |
| marital | Phân loại | Tình trạng hôn nhân (married, single, divorced) |
| education | Phân loại | Trình độ học vấn (basic.4y, high.school, university.degree, ...) |
| default | Phân loại | Có nợ xấu hay không |
| housing | Phân loại | Có vay mua nhà hay không |
| loan | Phân loại | Có vay tiêu dùng hay không |
| contact | Phân loại | Phương thức liên hệ (cellular, telephone) |
| month | Phân loại | Tháng liên hệ gần nhất |
| day_of_week | Phân loại | Ngày trong tuần liên hệ gần nhất |
| duration | Số | Thời lượng cuộc gọi (giây) — bị loại bỏ |
| campaign | Số | Số lần liên hệ trong chiến dịch này |
| pdays | Số | Số ngày từ lần liên hệ trước (999 = chưa từng) |
| previous | Số | Số lần liên hệ trước chiến dịch |
| poutcome | Phân loại | Kết quả chiến dịch trước (success, failure, nonexistent) |
| emp.var.rate | Số | Tỷ lệ biến động việc làm (quý) |
| cons.price.idx | Số | Chỉ số giá tiêu dùng (CPI, tháng) |
| cons.conf.idx | Số | Chỉ số niềm tin tiêu dùng (tháng) |
| euribor3m | Số | Lãi suất Euribor 3 tháng (ngày) |
| nr.employed | Số | Số lượng nhân viên (quý) |
| y | Phân loại | Biến mục tiêu: đăng ký tiền gửi (yes/no) |

Biến mục tiêu `y` phân bố mất cân bằng nghiêm trọng: 36.548 khách hàng (88,73%) không đăng ký và chỉ 4.640 khách hàng (11,27%) đăng ký, như thể hiện trong @fig:phanphoimuctieu.

![Phân phối biến mục tiêu: tỷ lệ đăng ký và không đăng ký tiền gửi](hinh/phan_phoi_muc_tieu.png){#fig:phanphoimuctieu width=8}

## Mục tiêu nghiên cứu

Mục tiêu tổng quát của đề tài là xây dựng và triển khai mô hình học máy dự đoán khách hàng đăng ký tiền gửi ngân hàng, có khả năng mở rộng trên hạ tầng phân tán.

Các mục tiêu cụ thể bao gồm:

1. Phân tích và tiền xử lý bộ dữ liệu Bank Marketing, xử lý vấn đề mất cân bằng lớp và chống rò rỉ dữ liệu (data leakage).
2. Xây dựng và so sánh ba mô hình phân loại: Logistic Regression, Random Forest và Gradient-Boosted Trees sử dụng Spark MLlib.
3. Tinh chỉnh siêu tham số bằng Cross-Validation để chọn mô hình tốt nhất.
4. Triển khai toàn bộ pipeline trên cụm Kubernetes thông qua Spark Operator, Docker và Helm.

## Phạm vi và đối tượng

Đối tượng nghiên cứu là bộ dữ liệu Bank Marketing (UCI) với 41.188 bản ghi. Phạm vi thực nghiệm bao gồm: phát triển trên Google Colab với PySpark ở chế độ local, sau đó đóng gói và triển khai trên cụm Kubernetes cục bộ (Minikube). Báo cáo không bao gồm triển khai trên môi trường cloud thực tế hay tích hợp vào hệ thống sản xuất của ngân hàng.

## Bố cục báo cáo

Báo cáo gồm bốn chương:

- Chương 1 trình bày tổng quan bài toán, mô tả dữ liệu, mục tiêu và phạm vi.
- Chương 2 giới thiệu cơ sở lý thuyết về các thuật toán học máy, pipeline xử lý dữ liệu và công nghệ triển khai.
- Chương 3 mô tả chi tiết phương pháp thực hiện: tiền xử lý, xây dựng mô hình, tinh chỉnh, kiến trúc hệ thống và triển khai Kubernetes.
- Chương 4 trình bày kết quả thực nghiệm, so sánh các mô hình và đánh giá.

# Cơ sở lý thuyết

Chương này trình bày nền tảng lý thuyết về các thuật toán học máy, độ đo đánh giá, và công nghệ xử lý dữ liệu phân tán được sử dụng trong đề tài.

## Bài toán phân loại nhị phân

Phân loại nhị phân (binary classification) là bài toán học có giám sát (supervised learning) trong đó mô hình học cách gán một trong hai nhãn cho mỗi mẫu dữ liệu. Trong bài toán này, hai nhãn tương ứng với "đăng ký" (positive, $y = 1$) và "không đăng ký" (negative, $y = 0$) [2].

## Các thuật toán phân loại

### Logistic Regression

Logistic Regression (hồi quy logistic) là mô hình tuyến tính sử dụng hàm sigmoid để ánh xạ tổ hợp tuyến tính của đặc trưng đầu vào thành xác suất thuộc lớp dương [2]:

$$ P(y=1 \mid x) = \sigma(w^T x + b) = \frac{1}{1 + e^{-(w^T x + b)}} $$ {#eq:logistic}

trong đó $w$ là vectơ trọng số, $b$ là hệ số chệch, $\sigma$ là hàm sigmoid. Mô hình được tối ưu bằng cách cực tiểu hàm mất mát log-loss. Logistic Regression có ưu điểm là nhanh, dễ giải thích và thường được dùng làm mốc so sánh (baseline) [3].

### Random Forest

Random Forest (rừng ngẫu nhiên) là phương pháp ensemble learning kết hợp nhiều cây quyết định (decision tree) được xây dựng độc lập trên các tập con dữ liệu khác nhau (bootstrap sampling). Kết quả cuối cùng được quyết định theo đa số phiếu bầu (majority voting) [4]:

$$ \hat{y} = \text{mode}\{h_1(x), h_2(x), \ldots, h_T(x)\} $$ {#eq:rf}

trong đó $h_t(x)$ là dự đoán của cây thứ t, T là tổng số cây. Random Forest giảm hiện tượng overfitting so với cây đơn lẻ nhờ tính ngẫu nhiên trong quá trình xây dựng [4].

### Gradient-Boosted Trees

Gradient-Boosted Trees (GBT) xây dựng tập hợp cây quyết định theo cách tuần tự: mỗi cây mới được huấn luyện để sửa lỗi dư (residual error) của tập hợp các cây trước đó [5]:

$$ F_m(x) = F_{m-1}(x) + \eta \cdot h_m(x) $$ {#eq:gbt}

trong đó $F_m$ là mô hình tại bước m, $h_m$ là cây mới, $\eta$ là tốc độ học (learning rate). GBT thường đạt hiệu năng cao nhất trên dữ liệu dạng bảng nhờ cơ chế học sửa lỗi tuần tự [5].

## Các độ đo đánh giá

### Ma trận nhầm lẫn

Ma trận nhầm lẫn (Confusion Matrix) thể hiện bốn trường hợp dự đoán: True Positive (TP), True Negative (TN), False Positive (FP), False Negative (FN). Từ đó tính được các chỉ số đánh giá [2].

### AUC-ROC và AUC-PR

AUC-ROC (Area Under the Receiver Operating Characteristic Curve) đo khả năng phân biệt lớp dương và lớp âm của mô hình. Tuy nhiên, với dữ liệu mất cân bằng nghiêm trọng như bài toán này (chỉ 11% lớp dương), AUC-ROC có thể cho điểm cao ngay cả với mô hình kém vì nó tính cả khả năng nhận đúng lớp âm vốn quá dễ [6].

AUC-PR (Area Under the Precision-Recall Curve) chỉ tập trung vào lớp thiểu số nên phản ánh chính xác hơn khả năng tìm được khách hàng tiềm năng. Vì lý do này, AUC-PR được dùng làm tiêu chí chính khi tinh chỉnh mô hình trong đề tài [6].

### F1-Score

F1-Score là trung bình điều hòa của Precision (độ chính xác) và Recall (độ nhạy), cân bằng giữa hai yêu cầu không bỏ sót khách hàng tiềm năng và không gọi nhầm khách hàng không quan tâm [2]:

$$ F1 = 2 \cdot \frac{Precision \cdot Recall}{Precision + Recall} $$ {#eq:f1}

## Cross-Validation và tinh chỉnh siêu tham số

Cross-Validation (kiểm định chéo) k-fold chia tập huấn luyện thành k phần bằng nhau, lần lượt dùng một phần làm tập kiểm định và k-1 phần còn lại để huấn luyện, lấy trung bình điểm qua k lần. Phương pháp này kết hợp với lưới tham số (ParamGridBuilder) để tìm tổ hợp siêu tham số tốt nhất [3].

## Xử lý mất cân bằng lớp

Khi lớp thiểu số chỉ chiếm 11%, mô hình dễ rơi vào trạng thái đoán "không đăng ký" cho mọi khách hàng và vẫn đạt accuracy 89%. Kỹ thuật gán trọng số lớp (class weighting) giải quyết vấn đề này bằng cách phạt nặng hơn khi mô hình đoán sai lớp thiểu số [2]:

$$ w_{class} = \frac{N}{2 \cdot n_{class}} $$ {#eq:classweight}

trong đó $N$ là tổng số mẫu, $n_{class}$ là số mẫu thuộc lớp đó. Lớp thiểu số (yes) nhận trọng số lớn hơn.

## Chống rò rỉ dữ liệu

Rò rỉ dữ liệu (data leakage) xảy ra khi thông tin chỉ có sau khi biết kết quả lại được dùng để huấn luyện mô hình [1]. Trong bộ dữ liệu Bank Marketing, cột `duration` (thời lượng cuộc gọi) là ví dụ điển hình: giá trị này chỉ biết sau khi cuộc gọi kết thúc, tức là sau khi đã có kết quả. Dùng duration để huấn luyện sẽ cho AUC rất cao (trên 0,93) nhưng mô hình không thể triển khai thực tế vì khi dự đoán, chưa gọi thì chưa có thời lượng cuộc gọi. Chính các tác giả bộ dữ liệu tại Đại học Minho đã khuyến cáo loại bỏ cột này [1].

## Apache Spark và MLlib

Apache Spark là framework xử lý dữ liệu phân tán cho phép chạy tính toán song song trên nhiều máy. Spark MLlib cung cấp các thuật toán học máy dưới dạng Estimator (học từ dữ liệu qua hàm `fit()`) và Transformer (biến đổi dữ liệu qua hàm `transform()`), được ghép nối thành Pipeline [7].

Pipeline đảm bảo các bước tiền xử lý (StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler) chỉ được fit trên tập huấn luyện, tránh rò rỉ thông tin từ tập kiểm tra (preprocessing leakage) [7].

## Kubernetes và Spark Operator

Kubernetes là hệ thống điều phối container tự động, quản lý việc cấp phát tài nguyên, tạo và xóa pod (đơn vị chạy nhỏ nhất) [8]. Spark Operator là controller chạy trong cụm Kubernetes, theo dõi đối tượng SparkApplication và tự động tạo Driver pod, Executor pod để chạy job Spark ở chế độ cluster mode [9].

Docker đóng gói toàn bộ code, thư viện và dữ liệu thành image, đảm bảo chạy được trên bất kỳ máy nào có Docker engine [10]. Helm quản lý việc cài đặt các thành phần Kubernetes dưới dạng chart [11].

# Phương pháp thực hiện

Chương này mô tả chi tiết toàn bộ quy trình thực hiện đề tài: từ tiền xử lý dữ liệu, xây dựng pipeline học máy, đến kiến trúc triển khai trên Kubernetes.

## Quy trình tổng quát

Quy trình thực hiện đề tài chia thành hai giai đoạn chính. Giai đoạn 1 phát triển và thử nghiệm mô hình trên Google Colab với PySpark ở chế độ local. Giai đoạn 2 đóng gói code thành Docker image và triển khai trên cụm Kubernetes. Pipeline ML tổng quát được thể hiện trong @fig:pipeline.

![Luồng xử lý ML Pipeline gồm 10 bước, từ dữ liệu thô đến đánh giá mô hình](hinh/pipeline_ml.png){#fig:pipeline width=15}

## Môi trường và công cụ

@tbl:congcu liệt kê các công cụ được sử dụng trong đề tài.

Bảng: Công cụ và cấu hình thực nghiệm {#tbl:congcu widths=5,11}
| Hạng mục | Nội dung |
|---|---|
| Ngôn ngữ lập trình | Python 3.x |
| Framework xử lý dữ liệu | Apache Spark 4.0.2 (PySpark) |
| Thư viện học máy | Spark MLlib (LogisticRegression, RandomForestClassifier, GBTClassifier) |
| Môi trường phát triển | Google Colab (PySpark local[*]) |
| Container hóa | Docker (base image: apache/spark:4.0.2-python3) |
| Điều phối container | Kubernetes (Minikube, kubectl) |
| Quản lý Spark trên K8s | Spark Operator 2.6.0 (Helm chart từ Kubeflow) |
| Lưu trữ mô hình | PersistentVolumeClaim (PVC) 1 GiB |
| Dữ liệu | UCI Bank Marketing — bank-additional-full.csv (41.188 dòng, 21 cột) |

## Tiền xử lý dữ liệu

### Nạp và làm sạch dữ liệu

Dữ liệu được nạp bằng `spark.read.csv()` với dấu phân cách `;`. Các tên cột chứa dấu chấm (ví dụ `emp.var.rate`) được đổi thành dấu gạch dưới vì Spark SQL hiểu dấu chấm là ký hiệu truy cập trường lồng nhau. Dòng trùng lặp được loại bỏ bằng `dropDuplicates()`.

### Loại bỏ cột duration

Cột `duration` (thời lượng cuộc gọi tính bằng giây) bị loại bỏ hoàn toàn để chống rò rỉ dữ liệu (target leakage). Trong thực tế, ngân hàng cần dự đoán khách hàng tiềm năng trước khi gọi điện, lúc đó chưa có giá trị duration. Việc loại bỏ cột này khiến AUC giảm từ khoảng 0,94 xuống 0,80, nhưng đó mới là hiệu năng thật của mô hình [1].

### Xử lý cột pdays

Cột `pdays` ghi số ngày kể từ lần liên hệ trước, giá trị 999 nghĩa là chưa từng liên hệ. Nếu để nguyên, mô hình hiểu nhầm 999 là "rất lâu" và xếp cạnh các giá trị lớn thật. Cách xử lý: tách thành cột cờ `contacted_before` (0/1) và đổi 999 thành -1 trong cột `pdays_cleaned`.

### Mã hóa biến phân loại

Các biến phân loại được mã hóa qua hai bước trong Pipeline:

- `StringIndexer` đổi giá trị chuỗi thành số (ví dụ job: admin. → 0, blue-collar → 1). Tham số `handleInvalid='keep'` xử lý trường hợp tập kiểm tra có giá trị mới chưa thấy lúc huấn luyện.
- `OneHotEncoder` tách số thành nhiều cột 0/1, tránh để mô hình hiểu nhầm có thứ tự giữa các nghề nghiệp.

### Ghép đặc trưng và chuẩn hóa

`VectorAssembler` gom toàn bộ cột đã xử lý thành một vectơ đặc trưng duy nhất (yêu cầu bắt buộc của Spark MLlib). `StandardScaler` chuẩn hóa các cột số về cùng thang đo, tránh để cột có giá trị lớn (ví dụ `nr_employed` ~ 5.000) lấn át cột có giá trị nhỏ (ví dụ `emp_var_rate` ~ 0,08).

## Chia dữ liệu và cân bằng lớp

Dữ liệu được chia theo tỷ lệ 80% huấn luyện và 20% kiểm tra, phân tầng (stratified) theo nhãn để giữ nguyên tỷ lệ yes/no ở cả hai tập, cố định seed = 42 để đảm bảo tái lập kết quả. Trên tập huấn luyện: 29.287 mẫu "không" và 3.723 mẫu "có".

Trọng số lớp được tính chỉ trên tập huấn luyện theo @eq:classweight, tránh rò rỉ phân phối từ tập kiểm tra:

- Trọng số lớp "có" (yes): $w_{yes}$ = 33.010 / (2 × 3.723) = 4,433
- Trọng số lớp "không" (no): $w_{no}$ = 33.010 / (2 × 29.287) = 0,564

## Xây dựng và huấn luyện mô hình

Ba mô hình được huấn luyện và so sánh, tóm tắt trong @tbl:mohinh.

Bảng: Cấu hình các mô hình huấn luyện {#tbl:mohinh widths=5,5,6}
| Mô hình | Vai trò | Tham số chính |
|---|---|---|
| Logistic Regression | Mốc so sánh (baseline), mô hình tuyến tính nhanh | maxIter = 50 |
| Random Forest | Ensemble, kết hợp nhiều cây độc lập | numTrees = 100, maxDepth = 8 |
| GBT Classifier | Ensemble tuần tự, sửa lỗi dần | maxIter = 50, maxDepth = 5 |

### Tinh chỉnh siêu tham số

`CrossValidator` kết hợp lưới tham số (ParamGridBuilder) để tìm cấu hình tốt nhất. Random Forest được tinh chỉnh với numTrees ∈ {50, 150} và maxDepth ∈ {5, 10}, sử dụng 3-fold cross-validation và tiêu chí AUC-ROC. Kết quả tốt nhất: numTrees = 150, maxDepth = 10.

GBT được tinh chỉnh với maxDepth ∈ {3} và maxIter ∈ {3, 5}, sử dụng 2-fold cross-validation và tiêu chí AUC-PR. Mô hình GBT sau tinh chỉnh được chọn làm mô hình cuối cùng.

## Kiến trúc hệ thống

Kiến trúc tổng thể của hệ thống chia thành ba vùng như @fig:kientruc: vùng phát triển (Google Colab), vùng đóng gói (Docker, kubectl) và vùng thực thi (cụm Kubernetes).

![Kiến trúc tổng thể của hệ thống triển khai Spark trên Kubernetes](hinh/kien_truc_tong_the.png){#fig:kientruc width=15}

### Vùng phát triển (Google Colab)

Notebook Colab chạy PySpark ở chế độ `local[*]` (dùng hết CPU trên máy ảo Colab). Tại đây, nhóm thực hiện toàn bộ bước phân tích dữ liệu (EDA), xây dựng pipeline và so sánh mô hình. Khi kết quả đạt yêu cầu, logic từ notebook được tách thành file Python độc lập `bank_job.py`.

### Vùng đóng gói

File `Dockerfile` xây dựng Docker image `bank-spark:1.0` trên nền `apache/spark:4.0.2-python3`, chứa sẵn code `bank_job.py` và dữ liệu CSV. Image được nạp vào Minikube bằng lệnh `minikube image load`.

Đoạn code dưới đây thể hiện nội dung Dockerfile:

```dockerfile
FROM apache/spark:4.0.2-python3
USER root
RUN pip install --no-cache-dir numpy
WORKDIR /opt/spark/work-dir
COPY src/bank_job.py ./
COPY data/bank-additional-full.csv ./data/
RUN chown -R spark:spark /opt/spark/work-dir
USER spark
```
Code: Dockerfile đóng gói ứng dụng Spark

### Vùng thực thi (Kubernetes)

Cụm Kubernetes (Minikube) bao gồm các thành phần:

- **Spark Operator** (namespace `spark-operator`): controller cài qua Helm chart 2.6.0, liên tục theo dõi (watch) đối tượng SparkApplication và tự động tạo Driver pod.
- **Driver pod** (namespace `spark-jobs`): tiến trình điều phối job, lập DAG (Directed Acyclic Graph) và tạo Executor pod. Cấu hình: 1 core, 1 GiB RAM.
- **Executor pod #1 và #2**: mỗi pod có 1 core, 1 GiB RAM, nhận partition dữ liệu và tính toán song song. Job xong thì tự xóa.
- **PVC bank-models**: ổ đĩa 1 GiB tồn tại độc lập với pod, lưu trữ mô hình đã huấn luyện tại đường dẫn `/models`.
- **bank-model-exporter**: pod phụ dùng busybox để copy mô hình từ PVC về máy local qua `kubectl cp`.

@tbl:k8s mô tả các file manifest Kubernetes.

Bảng: Các file manifest Kubernetes {#tbl:k8s widths=5,11}
| File | Chức năng |
|---|---|
| spark-app.yml | Khai báo SparkApplication: image, mode cluster, driver/executor config, PVC mount, restartPolicy (tối đa 3 lần retry) |
| model-pvc.yml | Khai báo PersistentVolumeClaim 1 GiB, accessMode ReadWriteOnce |
| model-exporter.yml | Pod busybox mount PVC ở chế độ read-only để copy model ra ngoài |

## Quy trình triển khai

Quy trình triển khai trên Kubernetes gồm các bước chính:

1. Khởi động Minikube với 4 CPU, 8 GiB RAM.
2. Tạo namespace `spark-jobs` và cài Spark Operator qua Helm.
3. Tạo PVC `bank-models` để lưu kết quả.
4. Build Docker image và nạp vào Minikube.
5. Apply `spark-app.yml` để tạo SparkApplication. Operator tự động tạo Driver → Driver tạo 2 Executor → chạy job → ghi model vào PVC.
6. Dùng pod exporter để copy kết quả về máy local.

# Kết quả và đánh giá

Chương này trình bày kết quả thực nghiệm, so sánh hiệu năng giữa các mô hình và phân tích các yếu tố ảnh hưởng đến dự đoán.

## Phân tích dữ liệu khám phá (EDA)

### Phân phối tuổi khách hàng

@fig:phanphoituoi cho thấy tuổi khách hàng phân bố chủ yếu từ 25 đến 55, trung bình 40,0 tuổi. Phân phối lệch phải nhẹ với nhóm khách hàng nghỉ hưu (trên 60 tuổi) tạo thành đuôi dài.

![Phân phối tuổi khách hàng trong bộ dữ liệu](hinh/phan_phoi_tuoi.png){#fig:phanphoituoi width=15}

### Tỷ lệ đăng ký theo nghề nghiệp

@fig:tylenghenghiep thể hiện tỷ lệ đăng ký tiền gửi theo từng nhóm nghề nghiệp. Sinh viên (31,4%) và người nghỉ hưu (25,2%) có tỷ lệ đăng ký cao nhất, trong khi công nhân lao động chân tay (6,9%) và nhóm dịch vụ (8,1%) có tỷ lệ thấp nhất. Điều này gợi ý rằng khách hàng có thu nhập ổn định hoặc nhu cầu tích lũy (sinh viên tiết kiệm, người nghỉ hưu bảo toàn vốn) dễ quan tâm đến tiền gửi hơn.

![Tỷ lệ đăng ký tiền gửi thành công theo nhóm nghề nghiệp](hinh/ty_le_nghe_nghiep.png){#fig:tylenghenghiep width=15}

## Kết quả so sánh mô hình

@tbl:ketqua tổng hợp kết quả ba mô hình trên tập kiểm tra (8.178 mẫu). Tất cả các mô hình đều đã loại bỏ cột `duration` để đảm bảo kết quả phản ánh đúng hiệu năng thực tế.

Bảng: So sánh kết quả ba mô hình trên tập kiểm tra {#tbl:ketqua widths=5,3,3,3}
| Mô hình | AUC-ROC | Accuracy | F1-Score |
|---|---|---|---|
| Logistic Regression | 0,7713 | 0,8999 | 0,8777 |
| Random Forest | 0,7801 | 0,9008 | 0,8745 |
| GBT Classifier | 0,7843 | 0,8986 | 0,8773 |

@fig:sosanhmohinh trực quan hóa kết quả so sánh. GBT Classifier đạt AUC-ROC cao nhất (0,7843), cho thấy khả năng phân biệt giữa khách hàng sẽ đăng ký và không đăng ký tốt hơn hai mô hình còn lại. Logistic Regression tuy đơn giản nhưng cho F1-Score cao nhất (0,8777), chứng tỏ hiệu quả cân bằng giữa Precision và Recall.

![So sánh AUC-ROC và F1-Score của ba mô hình](hinh/so_sanh_mo_hinh.png){#fig:sosanhmohinh width=15}

## Kết quả sau tinh chỉnh

@tbl:tinhchinh trình bày kết quả trước và sau tinh chỉnh siêu tham số.

Bảng: Kết quả trước và sau tinh chỉnh siêu tham số {#tbl:tinhchinh widths=6,3,3,5}
| Mô hình | AUC-ROC | Accuracy | Ghi chú |
|---|---|---|---|
| Random Forest (mặc định) | 0,7801 | 0,9008 | numTrees=100, maxDepth=8 |
| Random Forest (CV tuned) | 0,7810 | 0,9011 | numTrees=150, maxDepth=10 |
| Logistic Regression (CV tuned) | 0,7713 | 0,8999 | regParam=0, elasticNetParam=0 |
| GBT (CV tuned, AUC-PR) | Tốt nhất | — | Mô hình được chọn cuối cùng |

Tinh chỉnh Cross-Validation cải thiện nhẹ AUC-ROC của Random Forest (từ 0,7801 lên 0,7810). GBT sau tinh chỉnh theo tiêu chí AUC-PR được chọn làm mô hình cuối cùng vì AUC-PR phù hợp hơn với dữ liệu mất cân bằng.

## Ma trận nhầm lẫn

@fig:matran thể hiện ma trận nhầm lẫn của mô hình Random Forest trên tập kiểm tra.

![Ma trận nhầm lẫn của mô hình Random Forest trên tập kiểm tra](hinh/ma_tran_nham_lan.png){#fig:matran width=8}

Mô hình nhận đúng 7.190 / 7.261 khách hàng không đăng ký (Specificity = 99,0%), nhưng chỉ nhận đúng 177 / 917 khách hàng đăng ký (Recall = 19,3%). Điều này cho thấy mô hình mặc định (không dùng class weight) thiên về dự đoán "không đăng ký". Khi áp dụng trọng số lớp (class weight), Recall tăng đáng kể lên khoảng 85-90%, đổi lại Accuracy giảm xuống 84,3%.

## Độ quan trọng đặc trưng

@fig:doquantrong trình bày 10 đặc trưng có ảnh hưởng lớn nhất đến kết quả dự đoán của mô hình Random Forest.

![Top 10 đặc trưng quan trọng nhất của mô hình Random Forest](hinh/do_quan_trong_dac_trung.png){#fig:doquantrong width=15}

Năm chỉ số kinh tế vĩ mô chiếm phần lớn ảnh hưởng: số lượng nhân viên (21,2%), lãi suất Euribor 3 tháng (12,2%), số ngày từ lần liên hệ trước (10,6%), tỷ lệ biến động việc làm (9,2%) và kết quả chiến dịch trước thành công (9,1%). Kết quả này cho thấy quyết định gửi tiết kiệm phụ thuộc mạnh vào bối cảnh kinh tế vĩ mô (lãi suất, thị trường lao động) hơn là đặc điểm cá nhân (tuổi chỉ chiếm 2,3%).

## So sánh hai bộ dữ liệu

@tbl:sosanhdataset và @fig:sosanhdataset so sánh kết quả Random Forest trên hai phiên bản dữ liệu.

Bảng: So sánh Random Forest trên hai bộ dữ liệu (đã loại bỏ duration) {#tbl:sosanhdataset widths=6,2,2,2,2}
| Bộ dữ liệu | Số dòng | Số cột | AUC-ROC | F1-Score |
|---|---|---|---|---|
| bank-full.csv (không có chỉ số vĩ mô) | 45.211 | 17 | 0,7787 | 0,8609 |
| bank-additional-full.csv (có chỉ số vĩ mô) | 41.188 | 21 | 0,7801 | 0,8745 |

![So sánh AUC-ROC giữa hai bộ dữ liệu](hinh/so_sanh_dataset.png){#fig:sosanhdataset width=8}

Bộ dữ liệu có thêm 5 chỉ số kinh tế vĩ mô (emp_var_rate, cons_price_idx, cons_conf_idx, euribor3m, nr_employed) giúp tăng AUC từ 0,7787 lên 0,7801 và F1 từ 0,8609 lên 0,8745. Điều này chứng minh các chỉ số vĩ mô mang thông tin giá trị cho bài toán dự đoán.

## Tổng hợp đánh giá

Bảng: Tổng hợp đánh giá theo từng mục tiêu {#tbl:tonghop widths=8,8}
| Mục tiêu | Kết quả đạt được |
|---|---|
| Tiền xử lý, chống data leakage | Đã loại bỏ duration, xử lý pdays, pipeline đảm bảo không rò rỉ tiền xử lý |
| So sánh 3 mô hình | GBT đạt AUC-ROC cao nhất (0,7843); LR cho F1 cao nhất (0,8777) |
| Tinh chỉnh Cross-Validation | RF tuned đạt AUC-ROC 0,7810; GBT tuned được chọn cuối cùng |
| Triển khai trên Kubernetes | Chạy thành công trên Minikube: Driver 1 pod + 2 Executor pod, model lưu trên PVC |

# Kết luận và hướng phát triển

## Kết luận

Đề tài đã hoàn thành các mục tiêu đề ra:

Thứ nhất, nhóm đã xây dựng pipeline xử lý dữ liệu và huấn luyện mô hình hoàn chỉnh trên Apache Spark MLlib, đảm bảo chống rò rỉ dữ liệu bằng cách loại bỏ cột duration và tính trọng số lớp chỉ trên tập huấn luyện.

Thứ hai, ba mô hình (Logistic Regression, Random Forest, Gradient-Boosted Trees) đã được huấn luyện và so sánh. GBT đạt AUC-ROC cao nhất (0,7843), phù hợp để xếp hạng khách hàng tiềm năng. Các chỉ số kinh tế vĩ mô (số lượng nhân viên, lãi suất Euribor) đóng vai trò quan trọng nhất trong dự đoán.

Thứ ba, toàn bộ pipeline đã được đóng gói bằng Docker và triển khai thành công trên cụm Kubernetes thông qua Spark Operator, chứng minh khả năng mở rộng lên hạ tầng phân tán.

## Hạn chế

- Thực nghiệm trên Minikube cục bộ, chưa kiểm chứng trên cụm cloud thực tế với dữ liệu lớn hơn.
- Job Kubernetes chạy ở chế độ demo (mẫu phân tầng 10% dữ liệu) để tiết kiệm tài nguyên.
- Mô hình chưa được tích hợp vào hệ thống sản xuất (serving) của ngân hàng.
- Chưa thực hiện phân tích SHAP (SHapley Additive exPlanations) để giải thích chi tiết từng dự đoán.

## Hướng phát triển

- Triển khai trên cụm Kubernetes thực tế (EKS, GKE) với toàn bộ dữ liệu để đánh giá hiệu năng ở quy mô lớn.
- Xây dựng API phục vụ dự đoán (model serving) bằng Spark Structured Streaming hoặc Flask/FastAPI.
- Áp dụng kỹ thuật giải thích mô hình (SHAP, LIME) để cung cấp lý do dự đoán cho từng khách hàng.
- Thử nghiệm thêm các thuật toán khác như XGBoost, LightGBM và mạng nơ-ron để so sánh.
- Kết hợp dữ liệu giao dịch và hành vi khách hàng bổ sung nếu có.

# Tài liệu tham khảo

[1] S. Moro, P. Cortez, P. Rita, "A data-driven approach to predict the success of bank telemarketing," *Decision Support Systems*, vol. 62, pp. 22–31, Jun. 2014, doi: 10.1016/j.dss.2014.03.001.
[2] C. M. Bishop, *Pattern Recognition and Machine Learning*. New York, NY, USA: Springer, 2006.
[3] T. Hastie, R. Tibshirani, J. Friedman, *The Elements of Statistical Learning*, 2nd ed. New York, NY, USA: Springer, 2009.
[4] L. Breiman, "Random Forests," *Machine Learning*, vol. 45, no. 1, pp. 5–32, 2001, doi: 10.1023/A:1010933404324.
[5] J. H. Friedman, "Greedy function approximation: A gradient boosting machine," *Annals of Statistics*, vol. 29, no. 5, pp. 1189–1232, 2001.
[6] J. Davis, M. Goadrich, "The relationship between Precision-Recall and ROC curves," in *Proc. 23rd Int. Conf. Machine Learning (ICML)*, 2006, pp. 233–240, doi: 10.1145/1143844.1143874.
[7] Apache Spark, "MLlib: Main guide," Apache Spark Documentation. [Online]. Available: https://spark.apache.org/docs/latest/ml-guide.html (truy cập 11/12/2025).
[8] Kubernetes, "What is Kubernetes?," Kubernetes Documentation. [Online]. Available: https://kubernetes.io/docs/concepts/overview/what-is-kubernetes/ (truy cập 11/12/2025).
[9] Kubeflow, "Spark Operator," GitHub. [Online]. Available: https://github.com/kubeflow/spark-operator (truy cập 11/12/2025).
[10] Docker, "Docker overview," Docker Documentation. [Online]. Available: https://docs.docker.com/get-started/overview/ (truy cập 11/12/2025).
[11] Helm, "Introduction to Helm," Helm Documentation. [Online]. Available: https://helm.sh/docs/ (truy cập 11/12/2025).
