import re
import time
import json
import random
import os
import urllib.request
from selenium import webdriver
from selenium.webdriver.common.by import By
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.common.exceptions import TimeoutException, NoSuchElementException
from kafka_fix import KafkaProducer
from kafka.errors import NoBrokersAvailable
from PIL import Image, ImageOps
import io

# ================== Biến toàn cục để theo dõi số thứ tự ==================
CURRENT_INDEX_FILE = "current_product_index.txt"
BASE_DATA_DIR = "DATA/object_detection"

def get_current_index():
    """Lấy số thứ tự hiện tại từ file"""
    try:
        if os.path.exists(CURRENT_INDEX_FILE):
            with open(CURRENT_INDEX_FILE, 'r', encoding='utf-8') as f:
                return int(f.read().strip())
        return 0
    except:
        return 0

def update_current_index(index):
    """Cập nhật số thứ tự hiện tại vào file"""
    try:
        with open(CURRENT_INDEX_FILE, 'w', encoding='utf-8') as f:
            f.write(str(index))
        print(f"💾 Đã cập nhật số thứ tự: {index}")
    except Exception as e:
        print(f"❌ Lỗi khi cập nhật số thứ tự: {e}")

def ensure_category_directory(category_en):
    """Đảm bảo thư mục category tồn tại"""
    try:
        category_dir = os.path.join(BASE_DATA_DIR, category_en)
        os.makedirs(category_dir, exist_ok=True)
        return category_dir
    except Exception as e:
        print(f"❌ Lỗi khi tạo thư mục category: {e}")
        return None

def get_image_info(img_url):
    """Lấy thông tin kích thước và shape của ảnh"""
    try:
        if not img_url or not img_url.startswith('http'):
            return None, None, None, None
            
        # Tải ảnh
        with urllib.request.urlopen(img_url) as response:
            img_data = response.read()
        
        # Mở ảnh với PIL
        img = Image.open(io.BytesIO(img_data))
        
        # Lấy kích thước
        width, height = img.size
        size_image = f"({height}, {width})"
        
        # Lấy số chiều
        if img.mode == 'L':  # Grayscale
            shape_image = 2
        elif img.mode == 'RGB':  # Color
            shape_image = 3
        elif img.mode == 'RGBA':  # Color với alpha
            shape_image = 4
        else:
            shape_image = len(img.mode)
        
        return size_image, shape_image, img_data, img
        
    except Exception as e:
        print(f"❌ Lỗi khi lấy thông tin ảnh {img_url}: {e}")
        return None, None, None, None

def resize_image_to_target(pil_img, target_size=(500, 500)):
    """Phóng to ảnh lên kích thước mục tiêu với chất lượng tốt"""
    try:
        # Lấy kích thước hiện tại
        original_width, original_height = pil_img.size
        
        # Nếu ảnh nhỏ hơn target, phóng to với chất lượng tốt
        if original_width < target_size[0] or original_height < target_size[1]:
            # Sử dụng LANCZOS resampling cho chất lượng tốt nhất
            resized_img = pil_img.resize(target_size, Image.Resampling.LANCZOS)
            print(f"   🔍 Đã phóng to ảnh từ {original_width}x{original_height} lên {target_size[0]}x{target_size[1]}")
            return resized_img
        else:
            # Nếu ảnh đã đủ lớn, giữ nguyên
            return pil_img
            
    except Exception as e:
        print(f"❌ Lỗi khi phóng to ảnh: {e}")
        return pil_img

def download_and_save_image(img_url, category_dir, image_name, source, category_en, product_index, resize_to_500=True):
    """Tải ảnh, phóng to lên 500x500 và lưu dưới dạng PNG"""
    try:
        if not img_url or not img_url.startswith('http'):
            return None
            
        # Lấy thông tin ảnh
        size_image, shape_image, img_data, pil_img = get_image_info(img_url)
        
        if not img_data or not pil_img:
            return None
        
        # Phóng to ảnh lên 500x500 nếu được yêu cầu
        if resize_to_500:
            original_size = pil_img.size
            pil_img = resize_image_to_target(pil_img, (500, 500))
            new_size = pil_img.size
            size_image = f"({new_size[1]}, {new_size[0]})"  # Cập nhật kích thước mới
        
        # Tạo tên file duy nhất với product index
        safe_image_name = f"{category_en}_{product_index:04d}_{image_name}"
        img_path = os.path.join(category_dir, f"{safe_image_name}.png")
        
        # Chuyển đổi và lưu ảnh dưới dạng PNG
        if pil_img.mode in ('RGBA', 'LA'):
            # Giữ kênh alpha nếu có
            pil_img.save(img_path, 'PNG', optimize=True)
        else:
            # Chuyển sang RGB nếu cần và lưu dưới dạng PNG
            rgb_img = pil_img.convert('RGB')
            rgb_img.save(img_path, 'PNG', optimize=True)
        
        # Tạo metadata
        metadata = {
            "image_url": img_url,
            "source": source,
            "category": category_en,
            "size_image": size_image,
            "shape_image": shape_image,
            "local_path": img_path,
            "saved_time": time.strftime("%Y-%m-%d %H:%M:%S"),
            "category_dir": category_dir,
            "format": "PNG",
            "resized_to_500x500": resize_to_500,
            "product_index": product_index,
            "image_name": safe_image_name
        }
        
        print(f"   💾 Đã lưu ảnh PNG: {safe_image_name}.png ({size_image})")
        return metadata
        
    except Exception as e:
        print(f"❌ Lỗi khi tải và lưu ảnh {img_url}: {e}")
        return None

def enhance_thumbnail_url(thumbnail_url):
    """Cải thiện URL thumbnail để lấy ảnh chất lượng cao hơn"""
    if not thumbnail_url:
        return thumbnail_url
    
    try:
        # Các pattern để cải thiện URL thumbnail Lazada
        enhancements = [
            # Thay thế kích thước nhỏ bằng kích thước lớn
            (r'_220x220\.', '_500x500.'),
            (r'_300x300\.', '_500x500.'),
            (r'\.jpg_\d+x\d+', '.jpg_500x500'),
            (r'\/\d+x\d+\/', '/500x500/'),
            (r'\.jpg\!', '.jpg!500x500'),
            # Xóa các tham số kích thước
            (r'\.jpg.*$', '.jpg'),
            (r'\.png.*$', '.png'),
        ]
        
        enhanced_url = thumbnail_url
        for pattern, replacement in enhancements:
            enhanced_url = re.sub(pattern, replacement, enhanced_url)
        
        if enhanced_url != thumbnail_url:
            print(f"   🔄 Cải thiện URL: {thumbnail_url[:80]}... -> {enhanced_url[:80]}...")
        
        return enhanced_url
        
    except Exception as e:
        print(f"❌ Lỗi khi cải thiện URL thumbnail: {e}")
        return thumbnail_url

def save_metadata(metadata_list, category_dir):
    """Lưu metadata vào file JSON trong thư mục category"""
    try:
        metadata_file = os.path.join(category_dir, "metadata.json")
        
        # Đọc metadata hiện tại nếu có
        existing_metadata = []
        if os.path.exists(metadata_file):
            with open(metadata_file, 'r', encoding='utf-8') as f:
                existing_metadata = json.load(f)
        
        # Thêm metadata mới
        existing_metadata.extend(metadata_list)
        
        # Lưu file
        with open(metadata_file, 'w', encoding='utf-8') as f:
            json.dump(existing_metadata, f, ensure_ascii=False, indent=4)
        
        print(f"💾 Đã lưu {len(metadata_list)} metadata vào {metadata_file}")
        return True
        
    except Exception as e:
        print(f"❌ Lỗi khi lưu metadata: {e}")
        return False

def save_progress(data, source):
    """Lưu tiến trình vào file JSON"""
    try:
        filename = f"{source}_products_progress.json"
        with open(filename, "w", encoding="utf-8") as f:
            json.dump({
                "current_index": get_current_index(),
                "products": data,
                "last_update": time.strftime("%Y-%m-%d %H:%M:%S"),
                "source": source
            }, f, ensure_ascii=False, indent=4)
        print(f"💾 Đã lưu tiến trình {source} - Sản phẩm: {len(data)}")
    except Exception as e:
        print(f"❌ Lỗi khi lưu tiến trình: {e}")

# ================== Kết nối Kafka ==================
for _ in range(5):
    try:
        producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        print("✅ Kết nối Kafka thành công")
        break
    except NoBrokersAvailable:
        print("⚠️ Kafka chưa sẵn sàng, thử lại sau 5s...")
        time.sleep(5)
else:
    raise Exception("❌ Không thể kết nối Kafka")

# ================== Setup Selenium ==================
driver_path = r"D:\chromedriver-win64\chromedriver.exe"
service = Service(driver_path)
options = Options()
options.add_argument("--disable-blink-features=AutomationControlled")
options.add_experimental_option("excludeSwitches", ["enable-automation"])
options.add_argument("--no-sandbox")
options.add_argument("--disable-dev-shm-usage")

driver = webdriver.Chrome(service=service, options=options)
detail_driver = webdriver.Chrome(service=service, options=options)

# ================== Hàm phụ trợ ==================
def detect_category_from_product(title, description=""):
    """Phát hiện category từ tên sản phẩm và mô tả"""
    title_lower = title.lower()
    description_lower = description.lower()
    
    # Danh sách từ khóa cho các category bằng tiếng Anh
    categories = {
        "cabinet": ["tủ", "tủ quần áo", "tủ giày", "tủ sách", "tủ bếp", "tủ lạnh", "tủ nhựa", 
                   "tủ gỗ", "tủ đựng", "cabinet", "wardrobe", "closet", "cupboard", "locker"],
        "bed": ["giường", "giường ngủ", "giường tầng", "giường gỗ", "giường sắt",
               "bed", "bedframe", "mattress", "headboard"],
        "shelf": ["kệ", "kệ sách", "kệ tivi", "kệ trang trí", "kệ gỗ", "kệ nhựa", "kệ kim loại",
                 "shelf", "shelving", "rack", "bookshelf", "display shelf"],
        "table": ["bàn", "bàn làm việc", "bàn học", "bàn trà", "bàn ăn", "bàn máy tính",
                 "table", "desk", "worktable", "dining table", "coffee table"],
        "scissors": ["kéo", "kéo cắt", "kéo thủ công", "kéo văn phòng", "kéo cắt vải",
                    "scissors", "shears", "cutter"],
        "sofa": ["sofa", "ghế sofa", "bộ sofa", "sofa da", "sofa vải", "sofa góc",
                "couch", "settee", "loveseat", "sofa bed"],
        "dishwasher": ["máy rửa chén", "máy rửa bát", "máy rửa chén bát", 
                      "dishwasher", "dish washing machine", "dish washer"],
        "toaster": ["toaster", "máy nướng bánh mì", "lò nướng bánh mì", "máy nướng bánh",
                   "bread toaster", "sandwich toaster"]
    }
    
    for category, keywords in categories.items():
        for keyword in keywords:
            if keyword in title_lower or keyword in description_lower:
                return category
    
    # Mặc định nếu không tìm thấy
    return "cabinet"

def get_product_details_lazada(product_link, product_index, product_title):
    """Lấy thông tin chi tiết và ảnh từ trang sản phẩm Lazada sử dụng XPath"""
    if not product_link:
        return None
        
    try:
        print(f"   Đang vào trang chi tiết Lazada...")
        detail_driver.get(product_link)
        time.sleep(3)
        
        product_details = {}
        
        # Lấy tên sản phẩm chi tiết
        try:
            product_details["detailed_name"] = detail_driver.find_element(By.CSS_SELECTOR, "h1.pdp-mod-product-badge-title").text.strip()
        except:
            try:
                product_details["detailed_name"] = detail_driver.find_element(By.TAG_NAME, "h1").text.strip()
            except:
                product_details["detailed_name"] = ""
        
        # Lấy mô tả sản phẩm
        try:
            product_details["description"] = detail_driver.find_element(By.CSS_SELECTOR, ".pdp-product-detail").text.strip()
        except:
            product_details["description"] = ""
        
        # Lấy category từ breadcrumb hoặc tự detect
        try:
            breadcrumb_elements = detail_driver.find_elements(By.CSS_SELECTOR, ".breadcrumb_item a")
            if breadcrumb_elements and len(breadcrumb_elements) > 1:
                product_details["detected_category"] = breadcrumb_elements[1].text.strip()
            else:
                product_details["detected_category"] = detect_category_from_product(
                    product_details["detailed_name"] or product_title, 
                    product_details["description"]
                )
        except:
            product_details["detected_category"] = detect_category_from_product(
                product_details["detailed_name"] or product_title, 
                product_details["description"]
            )
        
        # Lấy đánh giá
        try:
            product_details["rating"] = detail_driver.find_element(By.CSS_SELECTOR, ".score").text.strip()
        except:
            product_details["rating"] = ""
        
        try:
            product_details["review_count"] = detail_driver.find_element(By.CSS_SELECTOR, ".count").text.strip()
        except:
            product_details["review_count"] = ""
        
        # Lấy thông số kỹ thuật
        specs = {}
        try:
            spec_elements = detail_driver.find_elements(By.CSS_SELECTOR, ".specification-item")
            for spec in spec_elements:
                try:
                    key = spec.find_element(By.CSS_SELECTOR, ".key").text.strip()
                    value = spec.find_element(By.CSS_SELECTOR, ".value").text.strip()
                    specs[key] = value
                except:
                    continue
        except:
            pass
        product_details["specifications"] = specs
        
        # Lấy ảnh chi tiết - TẬP TRUNG VÀO ẢNH CHẤT LƯỢNG CAO
        detail_images = []
        all_found_images = set()
        
        # Các XPath pattern để tìm ảnh lớn
        xpath_patterns = [
            # Ảnh trong gallery chính - ưu tiên cao
            "//div[contains(@class, 'gallery-preview')]//img",
            "//div[contains(@class, 'pdp-gallery')]//img",
            "//div[contains(@class, 'image-viewer')]//img",
            "//div[contains(@class, 'magnifier')]//img",
            
            # Ảnh zoom chất lượng cao
            "//img[contains(@data-zoom-image, '.jpg')]",
            "//img[contains(@data-zoom-image, '.png')]",
            
            # Ảnh có chất lượng cao từ CDN
            "//img[contains(@src, 'images.lazada') and (contains(@src, '800x800') or contains(@src, '1000x1000'))]",
            "//img[contains(@data-src, 'images.lazada') and (contains(@data-src, '800x800') or contains(@data-src, '1000x1000'))]",
            
            # Ảnh trong mô tả sản phẩm
            "//div[contains(@class, 'pdp-detail')]//img[contains(@src, '.jpg')]",
            "//div[contains(@class, 'html-content')]//img[contains(@src, '.jpg')]",
        ]
        
        # Thử tìm ảnh bằng các XPath patterns
        for xpath_pattern in xpath_patterns:
            try:
                img_elements = detail_driver.find_elements(By.XPATH, xpath_pattern)
                if img_elements:
                    print(f"   🔍 XPath '{xpath_pattern[:50]}...' tìm thấy {len(img_elements)} ảnh")
                
                for img_elem in img_elements:
                    try:
                        # Thử nhiều thuộc tính để lấy URL ảnh chất lượng cao
                        img_url = None
                        attributes_to_try = [
                            'data-zoom-image',  # Ưu tiên ảnh zoom
                            'data-src', 
                            'src'
                        ]
                        
                        for attr in attributes_to_try:
                            try:
                                url = img_elem.get_attribute(attr)
                                if url and url.startswith('http') and ('.jpg' in url or '.png' in url or '.webp' in url):
                                    # Ưu tiên ảnh có kích thước lớn
                                    if any(size in url for size in ['800x800', '1000x1000', '500x500']):
                                        img_url = url
                                        break
                                    elif 'data-zoom-image' in attr:
                                        img_url = url  # Ưu tiên ảnh zoom
                                        break
                                    elif not img_url:  # Chỉ set nếu chưa có URL nào
                                        img_url = url
                            except:
                                continue
                        
                        if img_url and img_url.startswith('http'):
                            # Chuẩn hóa URL ảnh
                            if '.avif' in img_url:
                                img_url = img_url.replace('.avif', '.jpg')
                            
                            # Loại bỏ các ảnh icon, logo, thumbnail nhỏ
                            skip_patterns = [
                                'logo', 'icon', 'sprites', 'placeholder',
                                '50x50', '64x64', '80x80', '100x100',
                                'thumbnail', 'thumb', 'small', 'tiny'
                            ]
                            
                            if any(pattern in img_url.lower() for pattern in skip_patterns):
                                continue
                            
                            if img_url not in all_found_images:
                                all_found_images.add(img_url)
                                # Kiểm tra chất lượng ảnh
                                if any(quality in img_url for quality in ['800x800', '1000x1000', 'data-zoom']):
                                    print(f"    Tìm thấy ảnh chất lượng cao: {img_url[:80]}...")
                                else:
                                    print(f"   Thêm ảnh: {img_url[:80]}...")
                                
                    except Exception as img_e:
                        continue
                        
            except Exception as xpath_e:
                continue
        
        # Thử scroll để load thêm ảnh
        try:
            print("    Đang scroll để load thêm ảnh...")
            for i in range(3):
                detail_driver.execute_script("window.scrollBy(0, 500);")
                time.sleep(1)
        except:
            pass
        
        # Lọc và sắp xếp ảnh (ưu tiên ảnh lớn)
        filtered_images = []
        for img_url in all_found_images:
            # Bỏ qua ảnh quá nhỏ
            if any(size in img_url for size in ['50x50', '64x64', '80x80', '100x100']):
                continue
            filtered_images.append(img_url)
        
        # Ưu tiên ảnh có kích thước lớn hơn
        def get_image_priority(img_url):
            if '1000x1000' in img_url:
                return 1
            elif '800x800' in img_url:
                return 2
            elif '500x500' in img_url:
                return 3
            elif 'data-zoom-image' in img_url:
                return 4
            else:
                return 5
        
        filtered_images.sort(key=get_image_priority)
        detail_images = filtered_images[:10]  # Giới hạn 10 ảnh tốt nhất
        
        product_details["detail_images"] = detail_images
        print(f"    Lấy được {len(detail_images)} ảnh chất lượng cao từ trang chi tiết")
        
        return product_details
        
    except Exception as e:
        print(f" Lỗi khi lấy chi tiết sản phẩm Lazada: {e}")
        import traceback
        traceback.print_exc()
        return None

# ================== Crawl chính ==================
# Lấy số thứ tự hiện tại
current_index = get_current_index()
print(f" Số thứ tự bắt đầu: {current_index}")

# Đảm bảo thư mục base tồn tại
os.makedirs(BASE_DATA_DIR, exist_ok=True)

# Mapping từ category tiếng Việt sang tiếng Anh
category_mapping = {
    "tu": "cabinet",
    "giuong": "bed", 
    "ke": "shelf",
    "ban": "table",
    "scissors": "scissors",
    "sofa": "sofa",
    "may_rua_chen": "dishwasher",
    "toaster": "toaster"
}

# URL cho từng category để crawl (giữ nguyên URL tiếng Việt)
category_urls = {
    "tu": [
        "https://www.lazada.vn/tag/t%E1%BB%A7-qu%E1%BA%A7n-%C3%A1o/?catalog_redirect_tag=true&page=33&q=t%E1%BB%A7%20qu%E1%BA%A7n%20%C3%A1o",
        "https://www.lazada.vn/tag/t%E1%BB%A7-gi%C3%A0y/?catalog_redirect_tag=true&page=39&q=t%E1%BB%A7%20gi%C3%A0y", 
        "https://www.lazada.vn/tag/t%E1%BB%A7-b%E1%BA%BFp/?catalog_redirect_tag=true&page=20&q=t%E1%BB%A7%20b%E1%BA%BFp"
    ],
    "giuong": [
        "https://www.lazada.vn/tag/gi%C6%B0%E1%BB%9Dng-ng%E1%BB%A7/?catalog_redirect_tag=true&page=45&q=gi%C6%B0%E1%BB%9Dng%20ng%E1%BB%A7",
        "https://www.lazada.vn/tag/gi%C6%B0%E1%BB%9Dng-ng%E1%BB%A7/?catalog_redirect_tag=true&page=54&q=gi%C6%B0%E1%BB%9Dng%20ng%E1%BB%A7",
        "https://www.lazada.vn/tag/gi%C6%B0%E1%BB%9Dng-ng%E1%BB%A7/?catalog_redirect_tag=true&page25&q=gi%C6%B0%E1%BB%9Dng%20ng%E1%BB%A7",
        "https://www.lazada.vn/tag/gi%C6%B0%E1%BB%9Dng-ng%E1%BB%A7/?catalog_redirect_tag=true&page=30&q=gi%C6%B0%E1%BB%9Dng%20ng%E1%BB%A7",
        "https://www.lazada.vn/tag/gi%C6%B0%E1%BB%9Dng-ng%E1%BB%A7/?catalog_redirect_tag=true&page=26&q=gi%C6%B0%E1%BB%9Dng%20ng%E1%BB%A7"
    ],
    "ke": [
        "https://www.lazada.vn/tag/k%E1%BB%87-s%C3%A1ch/?catalog_redirect_tag=true&page=3&q=k%E1%BB%87%20s%C3%A1ch",
        "https://www.lazada.vn/tag/k%E1%BB%87-s%C3%A1ch/?catalog_redirect_tag=true&page=69&q=k%E1%BB%87%20s%C3%A1ch",
        "https://www.lazada.vn/tag/k%E1%BB%87-s%C3%A1ch/?catalog_redirect_tag=true&page=49&q=k%E1%BB%87%20s%C3%A1ch"
    ],
    "ban": [
        "https://www.lazada.vn/tag/b%C3%A0n/?catalog_redirect_tag=true&page=13&q=b%C3%A0n", 
        "https://www.lazada.vn/tag/b%C3%A0n/?catalog_redirect_tag=true&page=37&q=b%C3%A0n"
    ],
    "scissors": [
        "https://www.lazada.vn/catalog/?page=32&q=k%C3%A9o%20gia%20d%E1%BB%A5ng",
        "https://www.lazada.vn/catalog/?page=14&q=k%C3%A9o%20gia%20d%E1%BB%A5ng"
    ],
    "sofa": [
        "https://www.lazada.vn/catalog/?page=38&q=sofa",
        "https://www.lazada.vn/catalog/?page=8&q=sofa",
        "https://www.lazada.vn/catalog/?page=9&q=sofa",
        "https://www.lazada.vn/catalog/?page=60&q=sofa"
    ],
    "may_rua_chen": [
        "https://www.lazada.vn/tag/m%C3%A1y-r%E1%BB%ADa-ch%C3%A9n/?catalog_redirect_tag=true&page=76&q=m%C3%A1y%20r%E1%BB%ADa%20ch%C3%A9n",
        "https://www.lazada.vn/tag/m%C3%A1y-r%E1%BB%ADa-ch%C3%A9n/?catalog_redirect_tag=true&page=80&q=m%C3%A1y%20r%E1%BB%ADa%20ch%C3%A9n",
        "https://www.lazada.vn/tag/m%C3%A1y-r%E1%BB%ADa-ch%C3%A9n/?catalog_redirect_tag=true&page=10&q=m%C3%A1y%20r%E1%BB%ADa%20ch%C3%A9n"
    ],
    "toaster": [
        "https://www.lazada.vn/tag/toaster/?catalog_redirect_tag=true&page=102&q=toaster",
        "https://www.lazada.vn/tag/toaster/?catalog_redirect_tag=true&page=89&q=toaster"
    ]
}

all_cleaned_data = []
all_metadata = []
success_count = 0

# Crawl từng category
for category_vn, urls in category_urls.items():
    category_en = category_mapping.get(category_vn, category_vn)
    
    print(f"\n{'='*50}")
    print(f" ĐANG CRAWL CATEGORY: {category_en.upper()} ({category_vn})")
    print(f"{'='*50}")
    
    # Tạo thư mục category
    category_dir = ensure_category_directory(category_en)
    if not category_dir:
        print(f" Không thể tạo thư mục cho category {category_en}")
        continue
    
    for url in urls:
        print(f"\n Đang mở trang: {url}")
        try:
            driver.get(url)
            time.sleep(random.randint(5, 10))

            # Scroll để load sản phẩm
            print(" Đang scroll để load sản phẩm...")
            for i in range(3):
                driver.execute_script("window.scrollBy(0, 1500);")
                time.sleep(2)

            # Chờ sản phẩm xuất hiện
            WebDriverWait(driver, 30).until(
                EC.presence_of_all_elements_located((By.CSS_SELECTOR, "a[title][href]"))
            )

            # Crawl dữ liệu cơ bản từ trang list
            elems = driver.find_elements(By.CSS_SELECTOR, "a[title][href]")
            title = [elem.get_attribute("title") for elem in elems]
            links = [elem.get_attribute('href') for elem in elems]

            elems_price = driver.find_elements(By.CSS_SELECTOR, ".aBrP0")
            price = [elem.text for elem in elems_price]

            elems_discount = driver.find_elements(By.CSS_SELECTOR, ".WNoq3")
            discount_all = [elem.text for elem in elems_discount]

            elems_review = driver.find_elements(By.CSS_SELECTOR, "._6uN7R")
            review_all = [elem.text for elem in elems_review]

            # Ảnh sản phẩm thumbnail - CẢI THIỆN CHẤT LƯỢNG
            elems_img_containers = driver.find_elements(By.CSS_SELECTOR, ".picture-wrapper")
            images = []
            for container in elems_img_containers:
                try:
                    img_element = container.find_element(By.TAG_NAME, "img")
                    img_url = img_element.get_attribute("src") or img_element.get_attribute("data-src")
                    if img_url:
                        # Cải thiện URL thumbnail để lấy ảnh chất lượng cao hơn
                        enhanced_url = enhance_thumbnail_url(img_url)
                        images.append(enhanced_url)
                    else:
                        images.append(None)
                except:
                    images.append(None)

            # Xử lý từng sản phẩm trong category này
            category_cleaned_data = []
            category_metadata = []
            
            for idx, (t, p, d, r, l, img) in enumerate(zip(title, price, discount_all, review_all, links, images), start=1):
                if not t or "thắc mắc" in t.lower():
                    continue
                if l and "faq" in l.lower():
                    continue

                # Tính số thứ tự mới
                product_index = current_index + len(all_cleaned_data) + 1
                print(f"\n🔍 Đang xử lý sản phẩm {product_index}: {t[:50]}...")
                
                # Lấy thông tin chi tiết từ trang sản phẩm
                details = get_product_details_lazada(l, product_index, t)
                
                # Tính giá gốc
                original_price_str = None
                try:
                    price_num = int(re.sub(r"[^\d]", "", p)) if p else None
                    if d:
                        match = re.search(r"(\d+)%", d)
                        if match and price_num:
                            percent = int(match.group(1))
                            original_price = round(price_num / (1 - percent/100))
                            original_price_str = f"{original_price:,} ₫"
                except:
                    original_price_str = None

                product_data = {
                    "index_": product_index,
                    "title": t,
                    "price": p,
                    "discount": d,
                    "review": r,
                    "link_item": l,
                    "image_url": img,
                    "original_price": original_price_str,
                    "category": category_en,  # Lưu category tiếng Anh
                    "crawl_time": time.strftime("%Y-%m-%d %H:%M:%S"),
                    "source": "lazada"
                }
                
                # Thêm thông tin chi tiết nếu có
                if details:
                    product_data.update(details)
                    success_count += 1
                
                product_metadata = []
                
                # Tải và lưu ảnh thumbnail - PHÓNG TO LÊN 500x500
                if img:
                    metadata_thumb = download_and_save_image(
                        img, 
                        category_dir, 
                        "thumbnail", 
                        "lazada",
                        category_en,
                        product_index,  # Thêm product_index để tạo tên file
                        resize_to_500=True
                    )
                    if metadata_thumb:
                        product_metadata.append(metadata_thumb)
                        print(f"    Đã lưu ảnh thumbnail đã phóng to 500x500")
                
                # Tải và lưu ảnh chi tiết - CŨNG PHÓNG TO NẾU CẦN
                if details and "detail_images" in details:
                    for img_idx, detail_img in enumerate(details["detail_images"]):
                        metadata_detail = download_and_save_image(
                            detail_img,
                            category_dir,
                            f"image_{img_idx+1:02d}",
                            "lazada",
                            category_en,
                            product_index,  # Thêm product_index để tạo tên file
                            resize_to_500=True
                        )
                        if metadata_detail:
                            product_metadata.append(metadata_detail)
                    print(f"   Đã lưu {len([m for m in product_metadata if m])} ảnh đã phóng to 500x500")
                
                # Thêm metadata của sản phẩm này vào tổng
                all_metadata.extend(product_metadata)
                category_metadata.extend(product_metadata)
                category_cleaned_data.append(product_data)
                all_cleaned_data.append(product_data)
                
                producer.send('lazada-topic', value=product_data)
                
                # Cập nhật số thứ tự sau mỗi sản phẩm
                update_current_index(product_index)
                
                print(f" Đã gửi sản phẩm {product_index}: {t[:30]}...")
                print(f"    Category: {category_en}")
                print(f"    Ảnh đã lưu: {len(product_metadata)} (đã phóng to 500x500)")
                print(f"    Thư mục: {category_dir}")
                
                # Lưu tiến trình và metadata sau mỗi 2 sản phẩm
                if len(category_cleaned_data) % 2 == 0:
                    save_progress(all_cleaned_data, "lazada")
                    save_metadata(category_metadata, category_dir)
                    category_metadata = []  # Reset metadata tạm thời
                
                # Nghỉ giữa các request
                time.sleep(random.randint(2, 4))
                
                # Giới hạn số sản phẩm mỗi category
                if len(category_cleaned_data) >= 8:  # 8 sản phẩm mỗi category
                    print(f" Đã đạt giới hạn 8 sản phẩm cho category {category_en}")
                    break

            # Lưu metadata còn lại cho category này
            if category_metadata:
                save_metadata(category_metadata, category_dir)
                print(f" Đã lưu {len(category_metadata)} metadata cho category {category_en}")

        except Exception as e:
            print(f" Lỗi khi crawl URL {url}: {e}")
            continue

# Cập nhật số thứ tự cuối cùng
if all_cleaned_data:
    final_index = all_cleaned_data[-1]["index_"]
    update_current_index(final_index)

# Lưu metadata cuối cùng cho tất cả categories
categories_processed = set()
for metadata in all_metadata:
    if "category" in metadata:
        category = metadata["category"]
        if category not in categories_processed:
            category_dir = os.path.join(BASE_DATA_DIR, category)
            category_metadata = [m for m in all_metadata if m.get("category") == category]
            save_metadata(category_metadata, category_dir)
            categories_processed.add(category)

producer.flush()

# Lưu dữ liệu cuối cùng
with open("lazada_products_final.json", "w", encoding="utf-8") as f:
    json.dump(all_cleaned_data, f, ensure_ascii=False, indent=4)

save_progress(all_cleaned_data, "lazada")

driver.quit()
detail_driver.quit()

print(f"\n🎉 HOÀN THÀNH CRAWL TẤT CẢ CATEGORIES!")
print(f" THỐNG KÊ TỔNG QUÁT:")
print(f"   • Tổng sản phẩm đã crawl: {len(all_cleaned_data)}")
print(f"   • Tổng ảnh đã lưu: {len(all_metadata)}")
print(f"   • Định dạng ảnh: PNG (chất lượng cao)")
print(f"   • Kích thước ảnh: 500x500 (đã phóng to)")
print(f"   • Categories đã xử lý: {len(categories_processed)}")
print(f"   • Số thứ tự kết thúc: {get_current_index()}")
print(f"   • Dữ liệu lưu tại: {BASE_DATA_DIR}")
print(f"\n CHI TIẾT CATEGORIES:")
for category in categories_processed:
    category_count = len([p for p in all_cleaned_data if p.get("category") == category])
    image_count = len([m for m in all_metadata if m.get("category") == category])
    print(f"   • {category}: {category_count} sản phẩm, {image_count} ảnh PNG 500x500")