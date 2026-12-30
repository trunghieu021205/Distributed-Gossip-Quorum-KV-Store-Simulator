# Distributed Gossip and Quorum KV Store Simulator

## Thông tin sinh viên

- Họ và tên: Nguyễn Trung Hiếu
- MSSV: N23DCCN088

## Mục tiêu

Mô phỏng năm replica với quorum đọc/ghi Gifford, đọc phiên bản mới nhất, tombstone cho thao tác xóa và push-pull anti-entropy định kỳ giữa các peer ngẫu nhiên.

## Công nghệ

- Python 3.10 trở lên
- `threading`, `random` và `time` (thư viện chuẩn)

## Cài đặt

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

## Chạy

```powershell
python gossip_kv.py
```

Demo bật gossip với chu kỳ 2 giây, đợi một chu kỳ, sau đó chạy thêm các vòng hội tụ.

## Kiểm thử

```powershell
python -m pytest -q
```
