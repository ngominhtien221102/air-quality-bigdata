"""Tên tiếng Việt và vùng của các điểm, dùng cho bảng tổng hợp và dashboard."""

# tên tiếng Việt của 20 điểm trong ingestion/stations_catalog.py, xếp từ Bắc vào Nam
STATIONS = [
    ("VN-TN-001", "Thái Nguyên", "Miền Bắc"), ("VN-BN-001", "Bắc Ninh", "Miền Bắc"),
    ("VN-HN-001", "Hà Nội (Hoàn Kiếm)", "Miền Bắc"), ("VN-HN-002", "Hà Nội (Cầu Giấy)", "Miền Bắc"),
    ("VN-HN-003", "Hà Nội (Hà Đông)", "Miền Bắc"), ("VN-HP-001", "Hải Phòng", "Miền Bắc"),
    ("VN-QN-001", "Hạ Long", "Miền Bắc"),
    ("VN-TH-001", "Thanh Hóa", "Miền Trung"), ("VN-NA-001", "Vinh", "Miền Trung"),
    ("VN-HUE-001", "Huế", "Miền Trung"), ("VN-DN-001", "Đà Nẵng", "Miền Trung"),
    ("VN-KH-001", "Nha Trang", "Miền Trung"), ("VN-LD-001", "Đà Lạt", "Miền Trung"),
    ("VN-BD-001", "Bình Dương", "Miền Nam"), ("VN-DNA-001", "Biên Hòa", "Miền Nam"),
    ("VN-HCM-001", "TP.HCM (Quận 1)", "Miền Nam"), ("VN-HCM-002", "TP.HCM (Thủ Đức)", "Miền Nam"),
    ("VN-HCM-003", "TP.HCM (Bình Tân)", "Miền Nam"), ("VN-VT-001", "Vũng Tàu", "Miền Nam"),
    ("VN-CT-001", "Cần Thơ", "Miền Nam"),
]


def cell_name(station_id, duplicate_series):
    """Tên của một chuỗi PM2.5; các điểm chung ô lưới được gộp: 'Bình Dương, Biên Hòa, TP.HCM'."""
    names = {s: name for s, name, _ in STATIONS}
    ids = [station_id, *(duplicate_series or {}).get(station_id, [])]
    ids = [s for s, _, _ in STATIONS if s in ids] or ids
    inside, out = {names.get(s, s) for s in ids}, []
    for name in (names.get(s, s) for s in ids):
        city = name.split(" (")[0]
        whole = {x for x in names.values() if x.split(" (")[0] == city} <= inside      # mọi điểm của thành phố nằm trong ô
        label = city if whole else name
        if label not in out:
            out.append(label)
    return ", ".join(out)
