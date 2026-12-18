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
OPENAQ_ASEAN_LOCATIONS = {
    # --- Vietnam (VN) ---
    7441:    {"station_id": "OAQ-7441",    "station_name": "US Embassy Hanoi",           "country": "VN", "city": "Hanoi",            "region": "NORTH", "lat": 21.0215, "lon": 105.8188},
    2161290: {"station_id": "OAQ-2161290", "station_name": "Hanoi OpenAQ #2161290",      "country": "VN", "city": "Hanoi",            "region": "NORTH", "lat": 21.0285, "lon": 105.8542},
    2161291: {"station_id": "OAQ-2161291", "station_name": "Hanoi OpenAQ #2161291",      "country": "VN", "city": "Hanoi",            "region": "NORTH", "lat": 21.0330, "lon": 105.8100},
    2161292: {"station_id": "OAQ-2161292", "station_name": "Hanoi OpenAQ #2161292",      "country": "VN", "city": "Hanoi",            "region": "NORTH", "lat": 21.0150, "lon": 105.8250},
    2161293: {"station_id": "OAQ-2161293", "station_name": "Hanoi OpenAQ #2161293",      "country": "VN", "city": "Hanoi",            "region": "NORTH", "lat": 21.0400, "lon": 105.7850},
    2161294: {"station_id": "OAQ-2161294", "station_name": "Hanoi OpenAQ #2161294",      "country": "VN", "city": "Hanoi",            "region": "NORTH", "lat": 20.9950, "lon": 105.8450},
    2161295: {"station_id": "OAQ-2161295", "station_name": "Hanoi OpenAQ #2161295",      "country": "VN", "city": "Hanoi",            "region": "NORTH", "lat": 21.0500, "lon": 105.8300},
    3276359: {"station_id": "OAQ-3276359", "station_name": "Ho Chi Minh OpenAQ #3276359","country": "VN", "city": "Ho Chi Minh City", "region": "SOUTH", "lat": 10.7829, "lon": 106.7000},
    # --- Thailand (TH) ---
    225579:  {"station_id": "OAQ-225579",  "station_name": "Bangkok - PCD #225579",      "country": "TH", "city": "Bangkok",          "region": "ASEAN", "lat": 13.7563, "lon": 100.5018},
    225580:  {"station_id": "OAQ-225580",  "station_name": "Bangkok - PCD #225580",      "country": "TH", "city": "Bangkok",          "region": "ASEAN", "lat": 13.7367, "lon": 100.5231},
    225581:  {"station_id": "OAQ-225581",  "station_name": "Bangkok - PCD #225581",      "country": "TH", "city": "Bangkok",          "region": "ASEAN", "lat": 13.7900, "lon": 100.5500},
    225636:  {"station_id": "OAQ-225636",  "station_name": "Chiang Mai - PCD #225636",   "country": "TH", "city": "Chiang Mai",       "region": "ASEAN", "lat": 18.7883, "lon": 98.9853},
    # --- Indonesia (ID) ---
    8118:    {"station_id": "OAQ-8118",    "station_name": "Jakarta Central US Embassy", "country": "ID", "city": "Jakarta",          "region": "ASEAN", "lat": -6.1825, "lon": 106.8342},
    8172:    {"station_id": "OAQ-8172",    "station_name": "Jakarta South US Embassy",   "country": "ID", "city": "Jakarta",          "region": "ASEAN", "lat": -6.2367, "lon": 106.7932},
    # --- Singapore (SG) ---
    2178:    {"station_id": "OAQ-2178",    "station_name": "Singapore Central",          "country": "SG", "city": "Singapore",        "region": "ASEAN", "lat": 1.3521,  "lon": 103.8198},
    # --- Laos / Philippines / Malaysia (ASEAN regional comparison) ---
    10829:   {"station_id": "OAQ-10829",   "station_name": "Vientiane US Embassy",       "country": "LA", "city": "Vientiane",        "region": "ASEAN", "lat": 17.9757, "lon": 102.6331},
    225695:  {"station_id": "OAQ-225695",  "station_name": "Manila Metro #225695",       "country": "PH", "city": "Manila",           "region": "ASEAN", "lat": 14.5995, "lon": 120.9842},
}

# Major ASEAN benchmark cities for Open-Meteo regional comparison (Batch 2.1)
ASEAN_BENCHMARK_CITIES = [
    {"station_id": "TH-BKK-001", "station_name": "Bangkok Center",      "country": "TH", "city": "Bangkok",      "region": "ASEAN", "lat": 13.7563, "lon": 100.5018},
    {"station_id": "TH-CNX-001", "station_name": "Chiang Mai Center",   "country": "TH", "city": "Chiang Mai",   "region": "ASEAN", "lat": 18.7883, "lon": 98.9853},
    {"station_id": "ID-JKT-001", "station_name": "Jakarta Center",      "country": "ID", "city": "Jakarta",      "region": "ASEAN", "lat": -6.2088, "lon": 106.8456},
    {"station_id": "MY-KUL-001", "station_name": "Kuala Lumpur Center", "country": "MY", "city": "Kuala Lumpur", "region": "ASEAN", "lat": 3.1390,  "lon": 101.6869},
    {"station_id": "SG-SIN-001", "station_name": "Singapore Center",    "country": "SG", "city": "Singapore",    "region": "ASEAN", "lat": 1.3521,  "lon": 103.8198},
    {"station_id": "PH-MNL-001", "station_name": "Manila Center",       "country": "PH", "city": "Manila",       "region": "ASEAN", "lat": 14.5995, "lon": 120.9842},
]
