"""Vẽ tất cả biểu đồ cho báo cáo từ dữ liệu bank-additional-full.csv."""
import sys, os
SKILL_SCRIPTS = "/root/.claude/plugins/synced/87f2b9aa-d8aa-4e10-97f1-7c83f6d40f05_5587bdd9-bfde-44c6-abf4-b89ac6202bed/haui-bao-cao/skills/haui-bao-cao/scripts"
sys.path.insert(0, SKILL_SCRIPTS)
from chart_style import apply_style, save, FULL, WIDE, HALF, PALETTE, ACCENT, NEUTRAL
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import csv

apply_style()

DATA_PATH = "/home/user/bank-marketing-spark-on-k8s/data/bank-additional-full.csv"
OUT = "/home/user/bank-marketing-spark-on-k8s/baocao/hinh"

rows = []
with open(DATA_PATH, encoding="utf-8") as f:
    reader = csv.DictReader(f, delimiter=";")
    for r in reader:
        rows.append(r)

print(f"Loaded {len(rows)} rows")

# --- 1. Phân phối biến mục tiêu ---
yes_count = sum(1 for r in rows if r["y"] == "yes")
no_count = len(rows) - yes_count
fig, ax = plt.subplots(figsize=HALF)
bars = ax.bar(["Không (No)", "Có (Yes)"], [no_count, yes_count], color=[NEUTRAL, ACCENT], width=0.5)
for b in bars:
    h = b.get_height()
    pct = h / len(rows) * 100
    ax.text(b.get_x() + b.get_width()/2, h + 300, f"{h:,}\n({pct:.1f}%)", ha="center", va="bottom", fontsize=9)
ax.set_ylabel("Số lượng khách hàng")
ax.set_ylim(0, no_count * 1.15)
ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"{int(x):,}"))
save(fig, f"{OUT}/phan_phoi_muc_tieu.png")
print("1. phan_phoi_muc_tieu.png")

# --- 2. Tỷ lệ đăng ký theo nghề nghiệp ---
JOB_VI = {
    'admin.': 'Hành chính', 'blue-collar': 'Lao động\nchân tay', 'entrepreneur': 'Doanh nhân',
    'housemaid': 'Giúp việc', 'management': 'Quản lý', 'retired': 'Nghỉ hưu',
    'self-employed': 'Tự kinh\ndoanh', 'services': 'Dịch vụ', 'student': 'Sinh viên',
    'technician': 'Kỹ thuật', 'unemployed': 'Thất nghiệp', 'unknown': 'Không rõ',
}
job_yes = {}
job_total = {}
for r in rows:
    j = r["job"]
    job_total[j] = job_total.get(j, 0) + 1
    if r["y"] == "yes":
        job_yes[j] = job_yes.get(j, 0) + 1

jobs_sorted = sorted(job_total.keys(), key=lambda j: job_yes.get(j, 0)/job_total[j], reverse=True)
rates = [job_yes.get(j, 0)/job_total[j]*100 for j in jobs_sorted]
labels = [JOB_VI.get(j, j) for j in jobs_sorted]

fig, ax = plt.subplots(figsize=WIDE)
colors = [ACCENT if r > 15 else (PALETTE[2] if r > 10 else NEUTRAL) for r in rates]
bars = ax.barh(labels[::-1], rates[::-1], color=colors[::-1], height=0.6)
for b in bars:
    w = b.get_width()
    ax.text(w + 0.3, b.get_y() + b.get_height()/2, f"{w:.1f}%", ha="left", va="center", fontsize=8)
ax.set_xlabel("Tỷ lệ đăng ký thành công (%)")
ax.set_xlim(0, max(rates)*1.2)
save(fig, f"{OUT}/ty_le_nghe_nghiep.png")
print("2. ty_le_nghe_nghiep.png")

# --- 3. Phân phối tuổi ---
ages = [int(r["age"]) for r in rows]
fig, ax = plt.subplots(figsize=FULL)
ax.hist(ages, bins=30, color=ACCENT, edgecolor="white", linewidth=0.5, alpha=0.85)
ax.set_xlabel("Tuổi")
ax.set_ylabel("Số lượng khách hàng")
ax.axvline(sum(ages)/len(ages), color=PALETTE[2], linestyle="--", linewidth=1.2, label=f"Trung bình: {sum(ages)/len(ages):.1f}")
ax.legend()
save(fig, f"{OUT}/phan_phoi_tuoi.png")
print("3. phan_phoi_tuoi.png")

# --- 4. So sánh mô hình (kết quả từ notebook) ---
models = ["Logistic\nRegression", "Random\nForest", "GBT\nClassifier"]
auc_vals = [0.7713, 0.7801, 0.7843]
f1_vals = [0.8777, 0.8745, 0.8773]

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(6.3, 3.0))

bars1 = ax1.bar(models, auc_vals, color=[NEUTRAL, ACCENT, PALETTE[2]], width=0.5)
for b in bars1:
    ax1.text(b.get_x()+b.get_width()/2, b.get_height()+0.002, f"{b.get_height():.4f}", ha="center", va="bottom", fontsize=8)
ax1.set_ylabel("AUC-ROC")
ax1.set_ylim(0.75, 0.80)

bars2 = ax2.bar(models, f1_vals, color=[NEUTRAL, ACCENT, PALETTE[2]], width=0.5)
for b in bars2:
    ax2.text(b.get_x()+b.get_width()/2, b.get_height()+0.001, f"{b.get_height():.4f}", ha="center", va="bottom", fontsize=8)
ax2.set_ylabel("F1-Score")
ax2.set_ylim(0.86, 0.89)

fig.tight_layout(w_pad=2)
save(fig, f"{OUT}/so_sanh_mo_hinh.png")
print("4. so_sanh_mo_hinh.png")

# --- 5. Feature importance (top 10) ---
features = [
    ("Số lượng nhân viên", 21.18),
    ("Lãi suất Euribor 3 tháng", 12.20),
    ("Số ngày từ lần liên hệ trước", 10.59),
    ("Tỷ lệ biến động việc làm", 9.23),
    ("Kết quả chiến dịch trước (success)", 9.11),
    ("Chỉ số niềm tin tiêu dùng", 6.41),
    ("Chỉ số giá tiêu dùng (CPI)", 5.95),
    ("Tuổi", 2.32),
    ("Tháng liên hệ (tháng 10)", 2.00),
    ("Kết quả chiến dịch trước (failure)", 1.92),
]
names = [f[0] for f in features][::-1]
vals = [f[1] for f in features][::-1]

fig, ax = plt.subplots(figsize=WIDE)
colors_fi = [ACCENT if v > 5 else NEUTRAL for v in vals]
bars = ax.barh(names, vals, color=colors_fi, height=0.6)
for b in bars:
    w = b.get_width()
    ax.text(w + 0.2, b.get_y() + b.get_height()/2, f"{w:.1f}%", ha="left", va="center", fontsize=8)
ax.set_xlabel("Mức độ ảnh hưởng (%)")
ax.set_xlim(0, max(vals)*1.15)
save(fig, f"{OUT}/do_quan_trong_dac_trung.png")
print("5. do_quan_trong_dac_trung.png")

# --- 6. So sánh 2 bộ dữ liệu ---
datasets = ["bank-full.csv\n(17 cột)", "bank-additional-full.csv\n(21 cột)"]
auc_compare = [0.7787, 0.7801]
fig, ax = plt.subplots(figsize=HALF)
bars = ax.bar(datasets, auc_compare, color=[NEUTRAL, ACCENT], width=0.4)
for b in bars:
    ax.text(b.get_x()+b.get_width()/2, b.get_height()+0.0005, f"{b.get_height():.4f}", ha="center", va="bottom", fontsize=9)
ax.set_ylabel("AUC-ROC")
ax.set_ylim(0.77, 0.785)
save(fig, f"{OUT}/so_sanh_dataset.png")
print("6. so_sanh_dataset.png")

# --- 7. Ma trận nhầm lẫn ---
import numpy as np
cm = np.array([[7190, 71], [740, 177]])
fig, ax = plt.subplots(figsize=HALF)
im = ax.imshow(cm, cmap="Blues", aspect="auto")
ax.set_xticks([0, 1]); ax.set_yticks([0, 1])
ax.set_xticklabels(["Dự đoán:\nKhông (0)", "Dự đoán:\nCó (1)"], fontsize=8)
ax.set_yticklabels(["Thực tế:\nKhông (0)", "Thực tế:\nCó (1)"], fontsize=8)
for i in range(2):
    for j in range(2):
        color = "white" if cm[i,j] > 3000 else "black"
        ax.text(j, i, f"{cm[i,j]:,}", ha="center", va="center", fontsize=11, fontweight="bold", color=color)
save(fig, f"{OUT}/ma_tran_nham_lan.png")
print("7. ma_tran_nham_lan.png")

print("\nDone. All charts saved to", OUT)
