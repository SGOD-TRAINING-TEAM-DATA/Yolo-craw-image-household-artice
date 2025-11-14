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
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
from PIL import Image
import io
from urllib.parse import urljoin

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

def download_and_save_image_png(img_url, category_dir, image_name, source, category_en, product_index, resize_to_500=True):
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
            "product_index": product_index,
            "image_name": safe_image_name,
            "format": "PNG",
            "resized_to_500x500": resize_to_500
        }
        
        print(f"   💾 Đã lưu ảnh PNG: {safe_image_name}.png ({size_image})")
        return metadata
        
    except Exception as e:
        print(f"❌ Lỗi khi tải và lưu ảnh {img_url}: {e}")
        return None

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

def wait_for_products(driver, timeout=30):
    """Chờ sản phẩm xuất hiện với nhiều phương pháp"""
    print("🕒 Đang chờ sản phẩm xuất hiện...")
    
    # Phương pháp 1: Thử nhiều selector cho ZSofa
    selectors = [
        ".product",
        ".products",
        ".product-item",
        ".item-product",
        ".woocommerce-loop-product",
        ".product-type-simple",
        "[class*='product']",
        ".col-product",
        ".product-col"
    ]
    
    for selector in selectors:
        try:
            elements = WebDriverWait(driver, 5).until(
                EC.presence_of_all_elements_located((By.CSS_SELECTOR, selector))
            )
            if elements:
                print(f"✅ Tìm thấy {len(elements)} sản phẩm với: {selector}")
                return elements
        except:
            continue
    
    # Phương pháp 2: Tìm tất cả div có class chứa từ khóa
    try:
        all_divs = driver.find_elements(By.CSS_SELECTOR, "div[class]")
        product_divs = []
        for div in all_divs:
            class_name = div.get_attribute("class").lower()
            if any(keyword in class_name for keyword in ['product', 'item', 'prod']):
                # Kiểm tra xem có chứa ảnh và tên không
                try:
                    has_img = div.find_elements(By.TAG_NAME, "img")
                    has_name = div.find_elements(By.CSS_SELECTOR, "h1, h2, h3, h4, .name, .title, a[href*='san-pham']")
                    if has_img or has_name:
                        product_divs.append(div)
                except:
                    continue
        
        if product_divs:
            print(f"✅ Tìm thấy {len(product_divs)} sản phẩm bằng phương pháp tìm kiếm class")
            return product_divs
    except Exception as e:
        print(f"⚠️ Lỗi khi tìm sản phẩm bằng class: {e}")
    
    # Phương pháp 3: Tìm theo cấu trúc thông thường
    try:
        common_elements = driver.find_elements(By.CSS_SELECTOR, "div.col, div.item, div.product, li.product, .col-md-3, .col-sm-4, .col-xs-6")
        if common_elements:
            print(f"✅ Tìm thấy {len(common_elements)} phần tử tiềm năng")
            return common_elements
    except:
        pass
    
    print("❌ Không tìm thấy sản phẩm nào")
    return []

def is_non_product_image(img_url):
    """Kiểm tra xem ảnh có phải là ảnh sản phẩm không"""
    non_product_keywords = [
        'icon', 'logo', 'sprites', 'banner', 'header', 'footer',
        'avatar', 'social', 'loading', 'placeholder', 'advertisement'
    ]
    
    # Kiểm tra kích thước trong URL (loại bỏ ảnh quá nhỏ)
    size_patterns = [r'-\d+x\d+', r'/\d+x\d+/', r'_\d+x\d+']
    for pattern in size_patterns:
        if re.search(pattern, img_url):
            size_match = re.search(r'-(\d+)x(\d+)', img_url)
            if size_match:
                width, height = int(size_match.group(1)), int(size_match.group(2))
                if width < 200 or height < 200:  # Ảnh quá nhỏ
                    return True
    
    img_url_lower = img_url.lower()
    return any(keyword in img_url_lower for keyword in non_product_keywords)

def optimize_image_url(img_url):
    """Tối ưu hóa URL ảnh để lấy ảnh chất lượng cao nhất"""
    # Loại bỏ các tham số kích thước để lấy ảnh gốc
    optimized_url = re.sub(r'-\d+x\d+', '', img_url)
    
    # Loại bỏ các tham số chất lượng thấp
    optimized_url = re.sub(r'-\d+x\d+', '', optimized_url)
    
    # Loại bỏ các query string không cần thiết
    optimized_url = optimized_url.split('?')[0]
    optimized_url = optimized_url.split('#')[0]
    
    # Đảm bảo vẫn là URL hợp lệ
    if optimized_url.startswith('http'):
        return optimized_url
    else:
        return img_url

def detect_category_from_url(url):
    """Phát hiện category từ URL (trả về tiếng Anh)"""
    url_lower = url.lower()
    
    # Category mapping tiếng Việt sang tiếng Anh
    category_mapping = {
        'bed': ['giuong'],
        'sofa': ['sofa'],
        'table': ['ban']
    }
    
    for category_en, keywords in category_mapping.items():
        for keyword in keywords:
            if keyword in url_lower:
                return category_en
    
    return 'sofa'  # Mặc định

def detect_category_from_title(title):
    """Phát hiện category từ tên sản phẩm (trả về tiếng Anh)"""
    title_lower = title.lower()
    
    # Category mapping tiếng Việt sang tiếng Anh
    category_mapping = {
        'sofa': ['sofa', 'ghế'],
        'bed': ['giường', 'bed'],
        'cabinet': ['tủ', 'cabinet'],
        'table': ['bàn', 'table'],
        'shelf': ['kệ', 'shelf']
    }
    
    for category_en, keywords in category_mapping.items():
        for keyword in keywords:
            if keyword in title_lower:
                return category_en
    
    return 'sofa'  # Mặc định

def get_thumbnail_with_xpath(product_elem):
    """Lấy ảnh thumbnail bằng XPath - PHIÊN BẢN NÂNG CẤP CHO ZSOFA"""
    try:
        # Các XPath pattern để tìm ảnh thumbnail chất lượng cao
        xpath_patterns = [
            # Ưu tiên các ảnh lớn, chất lượng cao
            ".//img[contains(@src, 'upload') and not(contains(@src, 'thumb'))]",
            ".//img[contains(@src, 'product') and not(contains(@src, 'thumb'))]",
            ".//img[contains(@src, 'wp-content') and not(contains(@src, 'thumb'))]",
            ".//img[contains(@src, '.jpg') or contains(@src, '.png') or contains(@src, '.jpeg')]",
            ".//img[not(contains(@src, 'icon')) and not(contains(@src, 'logo')) and not(contains(@src, 'banner'))]",
            ".//img[@src]"
        ]
        
        for xpath_pattern in xpath_patterns:
            try:
                img_elements = product_elem.find_elements(By.XPATH, xpath_pattern)
                for img_elem in img_elements:
                    try:
                        # Lấy URL ảnh từ nhiều thuộc tính
                        img_url = (img_elem.get_attribute("src") or 
                                  img_elem.get_attribute("data-src") or 
                                  img_elem.get_attribute("data-original"))
                        
                        if img_url:
                            # Xử lý URL ảnh
                            if img_url.startswith('//'):
                                img_url = 'https:' + img_url
                            elif img_url.startswith('/'):
                                img_url = 'https://zsofa.vn' + img_url
                            
                            if img_url.startswith('http'):
                                # Loại bỏ ảnh icon, logo, banner
                                if any(x in img_url.lower() for x in ['icon', 'logo', 'banner', 'sprites', 'placeholder']):
                                    continue
                                
                                # Loại bỏ ảnh quá nhỏ
                                if any(x in img_url for x in ['50x50', '64x64', '80x80', '100x100']):
                                    continue
                                
                                # Kiểm tra kích thước ảnh thông qua URL pattern
                                size_pattern = re.search(r'(\d+)x(\d+)', img_url)
                                if size_pattern:
                                    width, height = int(size_pattern.group(1)), int(size_pattern.group(2))
                                    if width < 200 or height < 200:  # Bỏ qua ảnh quá nhỏ
                                        continue
                                
                                print(f"   ✅ Tìm thấy ảnh thumbnail chất lượng cao bằng XPath: {os.path.basename(img_url)}")
                                return img_url
                    except:
                        continue
            except:
                continue
        
        # Nếu không tìm thấy bằng XPath, thử phương pháp CSS thông thường
        try:
            img_elements = product_elem.find_elements(By.TAG_NAME, "img")
            for img_elem in img_elements:
                try:
                    img_url = img_elem.get_attribute("src") or img_elem.get_attribute("data-src")
                    if img_url:
                        if img_url.startswith('//'):
                            img_url = 'https:' + img_url
                        elif img_url.startswith('/'):
                            img_url = 'https://zsofa.vn' + img_url
                        
                        if img_url.startswith('http') and any(x in img_url.lower() for x in ['product', 'sp', 'giuong', 'sofa', 'upload', 'wp-content']):
                            return img_url
                except:
                    continue
        except:
            pass
        
        return ""
        
    except Exception as e:
        print(f"   ⚠️ Lỗi khi lấy ảnh thumbnail bằng XPath: {e}")
        return ""

def get_product_details_zsofa(product_link, product_index, product_title):
    """Lấy thông tin chi tiết và ảnh từ trang sản phẩm ZSofa - PHIÊN BẢN NÂNG CẤP VỚI XPATH"""
    if not product_link:
        return None
        
    try:
        print(f"   🌐 Đang vào trang chi tiết ZSofa...")
        detail_driver.get(product_link)
        time.sleep(3)
        
        product_details = {}
        
        # Lấy tên sản phẩm chi tiết
        try:
            product_details["detailed_name"] = detail_driver.find_element(By.CSS_SELECTOR, "h1.product_title, h1.title, h1, .product-name").text.strip()
        except:
            product_details["detailed_name"] = product_title
        
        # Lấy mô tả sản phẩm
        try:
            product_details["description"] = detail_driver.find_element(By.CSS_SELECTOR, ".woocommerce-Tabs-panel--description, .product-detail-content, .description, .content").text.strip()
        except:
            product_details["description"] = ""
        
        # Lấy thông số kỹ thuật
        specs = {}
        try:
            spec_elements = detail_driver.find_elements(By.CSS_SELECTOR, ".woocommerce-product-attributes, table, .specifications, .thong-so")
            for spec in spec_elements:
                try:
                    rows = spec.find_elements(By.CSS_SELECTOR, "tr, .row")
                    for row in rows:
                        try:
                            key_elem = row.find_element(By.CSS_SELECTOR, "td:first-child, .key, .label, th")
                            value_elem = row.find_element(By.CSS_SELECTOR, "td:last-child, .value, td")
                            key = key_elem.text.strip().rstrip(':')
                            value = value_elem.text.strip()
                            if key and value:
                                specs[key] = value
                        except:
                            continue
                except:
                    continue
        except:
            pass
        product_details["specifications"] = specs
        
        # ================== NÂNG CẤP PHẦN LẤY ẢNH CHI TIẾT BẰNG XPATH ==================
        print("   📸 Đang thu thập ảnh chi tiết bằng XPath...")
        detail_images = []
        all_found_images = set()
        
        # Các XPath pattern để tìm ảnh chất lượng cao
        xpath_patterns = [
            # Ưu tiên ảnh trong gallery
            "//div[contains(@class, 'gallery')]//img",
            "//div[contains(@class, 'product-image')]//img",
            "//div[contains(@class, 'woocommerce-product-gallery')]//img",
            "//div[contains(@class, 'image')]//img",
            "//div[contains(@class, 'picture')]//img",
            # Ảnh lớn không phải thumbnail
            "//img[contains(@src, 'upload') and not(contains(@src, 'thumb'))]",
            "//img[contains(@src, 'product') and not(contains(@src, 'thumb'))]",
            "//img[contains(@src, 'wp-content') and not(contains(@src, 'thumb'))]",
            "//img[not(contains(@src, 'icon')) and not(contains(@src, 'logo')) and (contains(@src, '.jpg') or contains(@src, '.png') or contains(@src, '.jpeg'))]",
            # Ảnh có kích thước lớn
            "//img[contains(@src, '800x800') or contains(@src, '1000x1000') or contains(@src, '1200x1200')]",
            # Tất cả ảnh có src hợp lệ
            "//img[@src]"
        ]
        
        for xpath_pattern in xpath_patterns:
            try:
                img_elements = detail_driver.find_elements(By.XPATH, xpath_pattern)
                print(f"   🔍 XPath '{xpath_pattern[:50]}...' tìm thấy {len(img_elements)} ảnh")
                
                for img_elem in img_elements:
                    try:
                        # Lấy URL ảnh từ nhiều thuộc tính
                        img_url = (img_elem.get_attribute("src") or 
                                  img_elem.get_attribute("data-src") or 
                                  img_elem.get_attribute("data-original") or
                                  img_elem.get_attribute("data-large_image"))
                        
                        if img_url:
                            # Xử lý URL ảnh
                            if img_url.startswith('//'):
                                img_url = 'https:' + img_url
                            elif img_url.startswith('/'):
                                img_url = 'https://zsofa.vn' + img_url
                            
                            if img_url.startswith('http'):
                                # Loại bỏ ảnh không phải sản phẩm
                                if any(x in img_url.lower() for x in ['icon', 'logo', 'banner', 'sprites', 'placeholder', 'loading']):
                                    continue
                                
                                # Loại bỏ ảnh thumbnail quá nhỏ
                                if any(x in img_url for x in ['50x50', '64x64', '80x80', '100x100', 'thumb/']):
                                    continue
                                
                                if img_url not in all_found_images:
                                    all_found_images.add(img_url)
                                    print(f"     ✅ Đã thêm ảnh: {os.path.basename(img_url)}")
                    except:
                        continue
            except:
                continue
        
        # Thử tìm ảnh trong các thẻ a có href đến ảnh lớn
        try:
            link_elements = detail_driver.find_elements(By.XPATH, "//a[contains(@href, '.jpg') or contains(@href, '.png') or contains(@href, '.jpeg')]")
            for link_elem in link_elements:
                try:
                    href = link_elem.get_attribute('href')
                    if href and href.startswith(('http', '//', '/')):
                        if href.startswith('//'):
                            href = 'https:' + href
                        elif href.startswith('/'):
                            href = 'https://zsofa.vn' + href
                        
                        if href not in all_found_images and any(ext in href.lower() for ext in ['.jpg', '.png', '.jpeg']):
                            all_found_images.add(href)
                            print(f"     🔗 Tìm thấy ảnh từ link: {os.path.basename(href)}")
                except:
                    continue
        except:
            pass
        
        # Chuyển set thành list và giới hạn số lượng
        detail_images = list(all_found_images)[:15]  # Giới hạn 15 ảnh
        
        product_details["detail_images"] = detail_images
        print(f"   📷 Đã thu thập được {len(detail_images)} ảnh chi tiết bằng XPath")
        
        return product_details
        
    except Exception as e:
        print(f"❌ Lỗi khi lấy chi tiết sản phẩm ZSofa: {e}")
        return None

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

# ================== CÁC URL CRAWL CHO TỪNG CATEGORY ==================
CATEGORY_URLS = {
    'bed': 'https://zsofa.vn/danh-muc/giuong/?srsltid=AfmBOoqkWRRQBg4wmGmc-vfSK0rrmRD0ukNQgvsAhMa0BRnEenz5itaw',
    'sofa': 'https://zsofa.vn/danh-muc/sofa-da-bo-nhap-khau/',
    'table': 'https://zsofa.vn/danh-muc/ban-sofa/'
}

# ================== Crawl ZSofa ==================
def crawl_zsofa_category(category_en, category_url):
    """Crawl một category cụ thể từ ZSofa"""
    
    # Lấy số thứ tự hiện tại
    current_index = get_current_index()
    print(f"\n{'='*60}")
    print(f"🚀 BẮT ĐẦU CRAWL CATEGORY: {category_en.upper()}")
    print(f"📊 Số thứ tự bắt đầu: {current_index}")
    print(f"🌐 URL: {category_url}")
    print(f"{'='*60}")

    # Đảm bảo thư mục base tồn tại
    os.makedirs(BASE_DATA_DIR, exist_ok=True)

    print(f"🌐 Đang mở trang ZSofa - {category_en}...")
    base_url = "https://zsofa.vn"

    driver.get(category_url)
    time.sleep(random.randint(5, 10))

    # Debug: lưu HTML để kiểm tra
    with open(f"debug_zsofa_{category_en}_page.html", "w", encoding="utf-8") as f:
        f.write(driver.page_source)
    print(f"💾 Đã lưu HTML trang {category_en} để debug")

    # Debug: chụp ảnh màn hình
    driver.save_screenshot(f"debug_zsofa_{category_en}_screenshot.png")
    print(f"📸 Đã chụp ảnh màn hình {category_en} để debug")

    # Kiểm tra title và URL
    print(f"📄 Title: {driver.title}")
    print(f"🔗 URL: {driver.current_url}")

    # Kiểm tra xem có nội dung nào không
    body_text = driver.find_element(By.TAG_NAME, "body").text
    print(f"📝 Số ký tự trong body: {len(body_text)}")

    print("📜 Đang scroll để load sản phẩm...")
    for i in range(3):
        driver.execute_script("window.scrollBy(0, 1500);")
        time.sleep(2)

    # Sử dụng hàm mới để tìm sản phẩm
    product_elements = wait_for_products(driver, 30)

    if not product_elements:
        print(f"🚨 Không tìm thấy sản phẩm cho category {category_en}")
        return []

    print(f"🔍 Tìm thấy {len(product_elements)} sản phẩm trên ZSofa - {category_en}")

    # Crawl dữ liệu cơ bản từ trang list
    products_data = []
    category_metadata_map = {}  # Dictionary để lưu metadata theo category

    for idx, product_elem in enumerate(product_elements[:15]):  # Giới hạn 15 sản phẩm
        try:
            # Tính số thứ tự mới
            product_index = current_index + len(products_data) + 1
            
            # Lấy tên sản phẩm - TÌM TẤT CẢ CÁC CÁCH CÓ THỂ
            title = ""
            try:
                # Thử nhiều selector cho tên sản phẩm
                name_selectors = [".product-title-info a", ".product-link", ".name", ".title", "h3", "h4", "h2", "a[href*='san-pham']", ".product-name", ".woocommerce-loop-product__title"]
                for selector in name_selectors:
                    try:
                        name_elems = product_elem.find_elements(By.CSS_SELECTOR, selector)
                        for name_elem in name_elems:
                            if name_elem.text.strip():
                                title = name_elem.text.strip()
                                break
                        if title:
                            break
                    except:
                        continue
            except:
                pass
            
            if not title:
                print(f"❌ Không lấy được tên sản phẩm {idx+1}, bỏ qua...")
                continue
            
            print(f"\n🔍 Đang xử lý sản phẩm {product_index}: {title[:50]}...")
            
            # Lấy link sản phẩm
            product_link = ""
            try:
                link_elems = product_elem.find_elements(By.CSS_SELECTOR, "a[href*='san-pham']")
                for link_elem in link_elems:
                    href = link_elem.get_attribute("href")
                    if href and 'san-pham' in href:
                        if href.startswith('/'):
                            product_link = base_url + href
                        else:
                            product_link = href
                        break
            except:
                pass
            
            # Lấy ảnh thumbnail BẰNG XPATH - PHIÊN BẢN NÂNG CẤP
            img_src = get_thumbnail_with_xpath(product_elem)
            
            # Lấy giá
            original_price = ""
            sale_price = ""
            discount = ""
            
            try:
                # Tìm tất cả các phần tử chứa giá
                price_elems = product_elem.find_elements(By.CSS_SELECTOR, ".price, .cost, .money, b, strong, .woocommerce-Price-amount, .amount")
                for price_elem in price_elems:
                    price_text = price_elem.text.strip()
                    if '₫' in price_text or any(c.isdigit() for c in price_text):
                        # Tách giá niêm yết và giá khuyến mãi
                        price_parts = re.findall(r'[\d.,]+', price_text)
                        if price_parts:
                            if len(price_parts) >= 2:
                                original_price = price_parts[0]
                                sale_price = price_parts[1]
                            else:
                                sale_price = price_parts[0]
                        
                        # Tìm discount
                        discount_match = re.search(r'(\d+)%', price_text)
                        if discount_match:
                            discount = discount_match.group(1) + "%"
                        
                        if sale_price:
                            break
            except:
                pass
            
            # Lấy thông tin chi tiết từ trang sản phẩm
            details = get_product_details_zsofa(product_link, product_index, title)
            
            # Xác định category (tiếng Anh)
            category_en = detect_category_from_title(title)
            
            # Tạo thư mục cho category
            category_dir = ensure_category_directory(category_en)
            if not category_dir:
                print(f"❌ Không thể tạo thư mục cho category {category_en}")
                continue

            product_data = {
                "index_": product_index,
                "title": title,
                "price": sale_price,
                "original_price": original_price,
                "discount": discount,
                "link_item": product_link,
                "image_url": img_src,
                "category": category_en,  # Lưu category tiếng Anh
                "crawl_time": time.strftime("%Y-%m-%d %H:%M:%S"),
                "source": "zsofa"
            }
            
            # Thêm thông tin chi tiết nếu có
            if details:
                product_data.update(details)
            
            product_metadata = []
            
            # Tải và lưu ảnh thumbnail - PHÓNG TO LÊN 500x500 VÀ LƯU PNG
            if img_src:
                metadata_thumb = download_and_save_image_png(
                    img_src, 
                    category_dir, 
                    "thumbnail", 
                    "zsofa",
                    category_en,
                    product_index,
                    resize_to_500=True  # PHÓNG TO ẢNH
                )
                if metadata_thumb:
                    product_metadata.append(metadata_thumb)
                    print(f"   ✅ Đã lưu ảnh thumbnail đã phóng to 500x500")
            
            # Tải và lưu ảnh chi tiết - PHÓNG TO LÊN 500x500 VÀ LƯU PNG
            if details and "detail_images" in details:
                for img_idx, detail_img in enumerate(details["detail_images"]):
                    metadata_detail = download_and_save_image_png(
                        detail_img,
                        category_dir,
                        f"image_{img_idx+1:02d}",
                        "zsofa",
                        category_en,
                        product_index,
                        resize_to_500=True  # PHÓNG TO ẢNH CHI TIẾT
                    )
                    if metadata_detail:
                        product_metadata.append(metadata_detail)
                print(f"   ✅ Đã lưu {len([m for m in product_metadata if m])} ảnh đã phóng to 500x500")
            
            # Thêm metadata vào dictionary theo category
            if category_en not in category_metadata_map:
                category_metadata_map[category_en] = []
            category_metadata_map[category_en].extend(product_metadata)
            
            products_data.append(product_data)
            producer.send('lazada-topic', value=product_data)
            
            # Cập nhật số thứ tự sau mỗi sản phẩm
            update_current_index(product_index)
            
            print(f"✅ Đã gửi sản phẩm {product_index}: {title[:30]}...")
            print(f"   📁 Category: {category_en}")
            print(f"   💰 Giá: {sale_price} | Giá gốc: {original_price} | Giảm: {discount}")
            print(f"   📷 Ảnh đã lưu: {len(product_metadata)} (đã phóng to 500x500, định dạng PNG)")
            
            # Lưu tiến trình sau mỗi 2 sản phẩm
            if (idx + 1) % 2 == 0:
                save_progress(products_data, f"zsofa_{category_en}")
                # Lưu metadata cho từng category
                for cat, meta_list in category_metadata_map.items():
                    cat_dir = os.path.join(BASE_DATA_DIR, cat)
                    if os.path.exists(cat_dir):
                        save_metadata(meta_list, cat_dir)
                        print(f"💾 Đã lưu {len(meta_list)} metadata cho category {cat}")
            
            # Nghỉ giữa các request
            time.sleep(random.randint(2, 4))

        except Exception as e:
            print(f"❌ Lỗi khi xử lý sản phẩm {idx+1}: {e}")
            continue

    # Lưu metadata cuối cùng cho tất cả categories
    for category_en, meta_list in category_metadata_map.items():
        category_dir = os.path.join(BASE_DATA_DIR, category_en)
        if os.path.exists(category_dir):
            save_metadata(meta_list, category_dir)
            print(f"💾 Đã lưu {len(meta_list)} metadata cuối cùng cho category {category_en}")

    return products_data

# ================== CHẠY CRAWL CHO TẤT CẢ CATEGORIES ==================
all_products_data = []

for category_en, category_url in CATEGORY_URLS.items():
    try:
        category_products = crawl_zsofa_category(category_en, category_url)
        all_products_data.extend(category_products)
        
        # Nghỉ giữa các category
        time.sleep(5)
        
    except Exception as e:
        print(f"❌ Lỗi khi crawl category {category_en}: {e}")
        continue

# Cập nhật số thứ tự cuối cùng
if all_products_data:
    final_index = all_products_data[-1]["index_"]
    update_current_index(final_index)

producer.flush()

# Lưu dữ liệu cuối cùng
with open("zsofa_products_final.json", "w", encoding="utf-8") as f:
    json.dump(all_products_data, f, ensure_ascii=False, indent=4)

save_progress(all_products_data, "zsofa")

driver.quit()
detail_driver.quit()

print(f"\n🎉 HOÀN THÀNH CRAWL ZSOFA!")
print(f"📊 Thống kê:")
print(f"   • Tổng sản phẩm đã crawl: {len(all_products_data)}")
print(f"   • Categories: {list(CATEGORY_URLS.keys())}")
print(f"   • Định dạng ảnh: PNG (chất lượng cao)")
print(f"   • Kích thước ảnh: 500x500 (đã phóng to)")
print(f"   • Số thứ tự kết thúc: {get_current_index()}")
print(f"   • Dữ liệu lưu tại: {BASE_DATA_DIR}")
print(f"\n📁 Chi tiết categories:")
category_counts = {}
for product in all_products_data:
    cat = product.get("category", "unknown")
    category_counts[cat] = category_counts.get(cat, 0) + 1

for category_en, count in category_counts.items():
    category_dir = os.path.join(BASE_DATA_DIR, category_en)
    image_count = 0
    if os.path.exists(category_dir):
        image_count = len([f for f in os.listdir(category_dir) if f.endswith('.png')])
    print(f"   • {category_en}: {count} sản phẩm, {image_count} ảnh PNG 500x500")