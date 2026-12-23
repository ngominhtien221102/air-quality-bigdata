"""Curated station catalog for Vietnam (3 regions: 20 cities/stations) and ASEAN OpenAQ locations."""

# 20 major Vietnam locations across North, Central, and South for Open-Meteo AQ + Weather & Simulation
VIETNAM_CITIES = [
    # --- NORTH (7) ---
    {"station_id": "VN-HN-001", "station_name": "Hanoi - Hoan Kiem", "country": "VN", "city": "Hanoi", "region": "NORTH", "lat": 21.0285, "lon": 105.8542},
    {"station_id": "VN-HN-002", "station_name": "Hanoi - Cau Giay", "country": "VN", "city": "Hanoi", "region": "NORTH", "lat": 21.0362, "lon": 105.7906},
    {"station_id": "VN-HN-003", "station_name": "Hanoi - Ha Dong", "country": "VN", "city": "Hanoi", "region": "NORTH", "lat": 20.9714, "lon": 105.7788},
    {"station_id": "VN-HP-001", "station_name": "Hai Phong Center", "country": "VN", "city": "Hai Phong", "region": "NORTH", "lat": 20.8449, "lon": 106.6881},
    {"station_id": "VN-BN-001", "station_name": "Bac Ninh Industrial", "country": "VN", "city": "Bac Ninh", "region": "NORTH", "lat": 21.1861, "lon": 106.0763},
    {"station_id": "VN-QN-001", "station_name": "Ha Long - Quang Ninh", "country": "VN", "city": "Quang Ninh", "region": "NORTH", "lat": 20.9599, "lon": 107.0425},
    {"station_id": "VN-TN-001", "station_name": "Thai Nguyen Center", "country": "VN", "city": "Thai Nguyen", "region": "NORTH", "lat": 21.5942, "lon": 105.8482},
    # --- CENTRAL (6) ---
    {"station_id": "VN-TH-001", "station_name": "Thanh Hoa Center", "country": "VN", "city": "Thanh Hoa", "region": "CENTRAL", "lat": 19.8067, "lon": 105.7852},
    {"station_id": "VN-NA-001", "station_name": "Vinh - Nghe An", "country": "VN", "city": "Vinh", "region": "CENTRAL", "lat": 18.6796, "lon": 105.6813},
    {"station_id": "VN-HUE-001", "station_name": "Hue Center", "country": "VN", "city": "Hue", "region": "CENTRAL", "lat": 16.4637, "lon": 107.5909},
    {"station_id": "VN-DN-001", "station_name": "Da Nang - Hai Chau", "country": "VN", "city": "Da Nang", "region": "CENTRAL", "lat": 16.0544, "lon": 108.2022},
    {"station_id": "VN-KH-001", "station_name": "Nha Trang - Khanh Hoa", "country": "VN", "city": "Nha Trang", "region": "CENTRAL", "lat": 12.2388, "lon": 109.1967},
    {"station_id": "VN-LD-001", "station_name": "Da Lat - Lam Dong", "country": "VN", "city": "Da Lat", "region": "CENTRAL", "lat": 11.9404, "lon": 108.4583},
    # --- SOUTH (7) ---
    {"station_id": "VN-HCM-001", "station_name": "Ho Chi Minh City - District 1", "country": "VN", "city": "Ho Chi Minh City", "region": "SOUTH", "lat": 10.7769, "lon": 106.7009},
    {"station_id": "VN-HCM-002", "station_name": "Ho Chi Minh City - Thu Duc", "country": "VN", "city": "Ho Chi Minh City", "region": "SOUTH", "lat": 10.8494, "lon": 106.7537},
    {"station_id": "VN-HCM-003", "station_name": "Ho Chi Minh City - Binh Tan", "country": "VN", "city": "Ho Chi Minh City", "region": "SOUTH", "lat": 10.7652, "lon": 106.6038},
    {"station_id": "VN-BD-001", "station_name": "Thu Dau Mot - Binh Duong", "country": "VN", "city": "Binh Duong", "region": "SOUTH", "lat": 10.9804, "lon": 106.6519},
    {"station_id": "VN-DNA-001", "station_name": "Bien Hoa - Dong Nai", "country": "VN", "city": "Dong Nai", "region": "SOUTH", "lat": 10.9574, "lon": 106.8427},
    {"station_id": "VN-VT-001", "station_name": "Vung Tau Center", "country": "VN", "city": "Vung Tau", "region": "SOUTH", "lat": 10.3460, "lon": 107.0843},
    {"station_id": "VN-CT-001", "station_name": "Can Tho Center", "country": "VN", "city": "Can Tho", "region": "SOUTH", "lat": 10.0452, "lon": 105.7469},
]

# Verified OpenAQ S3 archive location IDs across ASEAN (VN, TH, ID, SG, MY, PH)
# Schema: location_id -> metadata dict
# Moi location da doi chieu voi file that trong OpenAQ Archive (ten, toa do, co pm25, nam 2024).
# Kiem tra lai: python ingestion/download_openaq_asean.py --verify
OPENAQ_ASEAN_LOCATIONS = {
    # --- Vietnam (VN) ---
    7441:    {"station_id": "OAQ-7441", "station_name": "US Diplomatic Post Hanoi", "country": "VN", "city": "Hanoi", "region": "NORTH", "lat": 21.021939, "lon": 105.818806},
    2161290: {"station_id": "OAQ-2161290", "station_name": "An Khanh", "country": "VN", "city": "Hanoi", "region": "NORTH", "lat": 21.0024, "lon": 105.7181},
    2161291: {"station_id": "OAQ-2161291", "station_name": "Cau Dien", "country": "VN", "city": "Hanoi", "region": "NORTH", "lat": 21.0398, "lon": 105.7652},
    2161292: {"station_id": "OAQ-2161292", "station_name": "46 Luu Quang Vu", "country": "VN", "city": "Hanoi", "region": "NORTH", "lat": 21.0152, "lon": 105.7999},
    2161293: {"station_id": "OAQ-2161293", "station_name": "Chuc Son", "country": "VN", "city": "Hanoi", "region": "NORTH", "lat": 20.92, "lon": 105.7123},
    2161294: {"station_id": "OAQ-2161294", "station_name": "Cung thieu nhi", "country": "VN", "city": "Hanoi", "region": "NORTH", "lat": 21.0284, "lon": 105.8556},
    2161295: {"station_id": "OAQ-2161295", "station_name": "Dam Trau", "country": "VN", "city": "Hanoi", "region": "NORTH", "lat": 21.0119, "lon": 105.8644},
    3276359: {"station_id": "OAQ-3276359", "station_name": "One Verandah Ciel", "country": "VN", "city": "Ho Chi Minh City", "region": "SOUTH", "lat": 10.77698, "lon": 106.751552},
    # --- Thailand (TH) ---
    225580:  {"station_id": "OAQ-225580", "station_name": "National Housing Authority Klongchan", "country": "TH", "city": "Bangkok", "region": "ASEAN", "lat": 13.779873, "lon": 100.646009},
    225631:  {"station_id": "OAQ-225631", "station_name": "NESDC Office", "country": "TH", "city": "Bangkok", "region": "ASEAN", "lat": 13.756281, "lon": 100.514267},
    225650:  {"station_id": "OAQ-225650", "station_name": "Public Relations Department", "country": "TH", "city": "Bangkok", "region": "ASEAN", "lat": 13.783185, "lon": 100.540489},
    225579:  {"station_id": "OAQ-225579", "station_name": "Yupparaj Wittayalai School", "country": "TH", "city": "Chiang Mai", "region": "ASEAN", "lat": 18.7909333, "lon": 98.99},
    # --- Indonesia (ID) ---
    8637:    {"station_id": "OAQ-8637", "station_name": "US Diplomatic Post Jakarta Central", "country": "ID", "city": "Jakarta", "region": "ASEAN", "lat": -6.182536, "lon": 106.834236},
    8320:    {"station_id": "OAQ-8320", "station_name": "US Diplomatic Post Jakarta South", "country": "ID", "city": "Jakarta", "region": "ASEAN", "lat": -6.236704, "lon": 106.793244},
    # --- Singapore (SG) ---
    367925:  {"station_id": "OAQ-367925", "station_name": "Singapore Central", "country": "SG", "city": "Singapore", "region": "ASEAN", "lat": 1.35735, "lon": 103.82},
    # --- Laos / Philippines. Malaysia: chua tim duoc tram OpenAQ du du lieu, chi co Open-Meteo ---
    8893:    {"station_id": "OAQ-8893", "station_name": "US Diplomatic Post Vientiane", "country": "LA", "city": "Vientiane", "region": "ASEAN", "lat": 17.896122, "lon": 102.64},
    3015285: {"station_id": "OAQ-3015285", "station_name": "Manila (OpenAQ 3015285)", "country": "PH", "city": "Manila", "region": "ASEAN", "lat": 14.58853, "lon": 121.05822},
}

# ID tung nam trong danh muc nhung tro sai noi (8118 = New Delhi, 8172 = Kolkata, 2178 = New Mexico, 10829 = Na Uy,
# 225695 = Oklahoma, 225581 = Nan, 225636 = Saraburi). seed_stations_pg.py danh dau is_active = FALSE.
RETIRED_STATION_IDS = ["OAQ-8118", "OAQ-8172", "OAQ-2178", "OAQ-10829", "OAQ-225695", "OAQ-225581", "OAQ-225636"]

# Major ASEAN benchmark cities for Open-Meteo regional comparison (Batch 2.1)
ASEAN_BENCHMARK_CITIES = [
    {"station_id": "TH-BKK-001", "station_name": "Bangkok Center",      "country": "TH", "city": "Bangkok",      "region": "ASEAN", "lat": 13.7563, "lon": 100.5018},
    {"station_id": "TH-CNX-001", "station_name": "Chiang Mai Center",   "country": "TH", "city": "Chiang Mai",   "region": "ASEAN", "lat": 18.7883, "lon": 98.9853},
    {"station_id": "ID-JKT-001", "station_name": "Jakarta Center",      "country": "ID", "city": "Jakarta",      "region": "ASEAN", "lat": -6.2088, "lon": 106.8456},
    {"station_id": "MY-KUL-001", "station_name": "Kuala Lumpur Center", "country": "MY", "city": "Kuala Lumpur", "region": "ASEAN", "lat": 3.1390,  "lon": 101.6869},
    {"station_id": "SG-SIN-001", "station_name": "Singapore Center",    "country": "SG", "city": "Singapore",    "region": "ASEAN", "lat": 1.3521,  "lon": 103.8198},
    {"station_id": "PH-MNL-001", "station_name": "Manila Center",       "country": "PH", "city": "Manila",       "region": "ASEAN", "lat": 14.5995, "lon": 120.9842},
]
