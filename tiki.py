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

def download_and_save_image_png(img_url, category_dir, image_name, source, category_en, product_index, product_title, resize_to_500=True):
    """Tải ảnh, phóng to lên 500x500 và lưu dưới dạng PNG chất lượng cao"""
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
        
        # Chuyển đổi và lưu ảnh dưới dạng PNG với chất lượng cao
        if pil_img.mode in ('RGBA', 'LA'):
            # Giữ kênh alpha nếu có
            pil_img.save(img_path, 'PNG', optimize=True)
        else:
            # Chuyển sang RGB nếu cần và lưu dưới dạng PNG
            rgb_img = pil_img.convert('RGB')
            rgb_img.save(img_path, 'PNG', optimize=True)
        
        # Tạo metadata - THÊM TRƯỜNG TITLE VÀO METADATA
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
            "image_name": safe_image_name,
            "title": product_title  # THÊM TITLE VÀO METADATA
        }
        
        print(f"   💾 Đã lưu ảnh PNG: {safe_image_name}.png ({size_image})")
        print(f"   📝 Title trong metadata: {product_title[:50]}...")
        return metadata
        
    except Exception as e:
        print(f"❌ Lỗi khi tải và lưu ảnh {img_url}: {e}")
        return None

def enhance_thumbnail_url(thumbnail_url):
    """Cải thiện URL thumbnail để lấy ảnh chất lượng cao hơn"""
    if not thumbnail_url:
        return thumbnail_url
    
    try:
        # Các pattern để cải thiện URL thumbnail Tiki
        enhancements = [
            # Thay thế kích thước nhỏ bằng kích thước lớn
            (r'_220x220\.', '_500x500.'),
            (r'_300x300\.', '_500x500.'),
            (r'_80x80\.', '_500x500.'),
            (r'_100x100\.', '_500x500.'),
            (r'\.jpg_\d+x\d+', '.jpg_500x500'),
            (r'\/\d+x\d+\/', '/500x500/'),
            # Xóa các tham số kích thước
            (r'\.jpg.*$', '.jpg'),
            (r'\.png.*$', '.png'),
            (r'\.webp.*$', '.jpg'),  # Chuyển webp sang jpg
            # Tiki specific patterns
            (r'thumb/', ''),
            (r'/thumb/', '/'),
            (r'_thumb', ''),
            (r'tiki-fast', ''),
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

def wait_for_products_tiki(driver, timeout=30):
    """Chờ sản phẩm xuất hiện trên trang Tiki"""
    print("🕒 Đang chờ sản phẩm xuất hiện...")
    
    # Các selector cho sản phẩm Tiki
    selectors = [
        ".product-item",
        "[data-view-id*='product']",
        ".product-box",
        ".product",
        ".item",
        "a[href*='.html']"
    ]
    
    for selector in selectors:
        try:
            elements = WebDriverWait(driver, 5).until(
                EC.presence_of_all_elements_located((By.CSS_SELECTOR, selector))
            )
            if elements and len(elements) > 5:  # Đảm bảo có đủ sản phẩm
                print(f"✅ Tìm thấy {len(elements)} sản phẩm với: {selector}")
                return elements
        except:
            continue
    
    print("❌ Không tìm thấy sản phẩm nào")
    return []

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
options.add_argument("--user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")

driver = webdriver.Chrome(service=service, options=options)
detail_driver = webdriver.Chrome(service=service, options=options)

# ================== Hàm phụ trợ Tiki ==================
def detect_category_from_title(title):
    """Phát hiện category từ tên sản phẩm"""
    title_lower = title.lower()
    
    # Danh sách từ khóa cho các category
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
            if keyword in title_lower:
                return category
    
    return "cabinet"  # Mặc định

def get_all_product_images_tiki(product_link, product_index, product_title):
    """Lấy TOÀN BỘ ảnh từ trang chi tiết sản phẩm Tiki"""
    if not product_link:
        return None
        
    try:
        print(f"   🌐 Đang vào trang chi tiết Tiki để lấy TOÀN BỘ ảnh...")
        detail_driver.get(product_link)
        time.sleep(5)  # Tăng thời gian chờ để trang load hoàn toàn
        
        product_details = {}
        
        # Lấy tên sản phẩm chi tiết
        try:
            name_selectors = [
                "h1.title",
                ".product-name h1",
                ".product-detail h1", 
                "h1[itemprop='name']",
                ".name h1"
            ]
            for selector in name_selectors:
                try:
                    name_elem = detail_driver.find_element(By.CSS_SELECTOR, selector)
                    if name_elem.text.strip():
                        product_details["detailed_name"] = name_elem.text.strip()
                        break
                except:
                    continue
            if "detailed_name" not in product_details:
                product_details["detailed_name"] = product_title
        except:
            product_details["detailed_name"] = product_title
        
        # Lấy mô tả sản phẩm
        try:
            desc_selectors = [
                ".product-description",
                ".description", 
                ".content",
                ".top-feature-item",
                "[data-view-id='pdp_details_tab_content']"
            ]
            for selector in desc_selectors:
                try:
                    desc_elem = detail_driver.find_element(By.CSS_SELECTOR, selector)
                    if desc_elem.text.strip():
                        product_details["description"] = desc_elem.text.strip()
                        break
                except:
                    continue
        except:
            product_details["description"] = ""
        
        # Lấy giá sản phẩm chi tiết
        try:
            price_selectors = [
                ".product-price__current-price",
                ".final-price",
                ".price-discount__price",
                "[data-view-id='pdp_price']"
            ]
            for selector in price_selectors:
                try:
                    price_elem = detail_driver.find_element(By.CSS_SELECTOR, selector)
                    if price_elem.text.strip():
                        product_details["detailed_price"] = price_elem.text.strip()
                        break
                except:
                    continue
        except:
            product_details["detailed_price"] = ""
        
        # ================== PHẦN QUAN TRỌNG: LẤY TOÀN BỘ ẢNH ==================
        print("   📸 Đang thu thập TOÀN BỘ ảnh từ trang chi tiết Tiki...")
        
        all_images = set()
        max_scroll_attempts = 5
        
        # Cuộn trang để load tất cả ảnh
        for i in range(max_scroll_attempts):
            try:
                detail_driver.execute_script("window.scrollTo(0, document.body.scrollHeight * %f);" % ((i + 1) / max_scroll_attempts))
                time.sleep(2)
            except:
                pass
        
        # PHƯƠNG PHÁP 1: Tìm tất cả thẻ img trong trang
        try:
            img_elements = detail_driver.find_elements(By.TAG_NAME, "img")
            print(f"   🔍 Tìm thấy {len(img_elements)} thẻ img trong trang")
            
            for img_elem in img_elements:
                try:
                    # Lấy URL ảnh từ nhiều thuộc tính khác nhau
                    img_url = (img_elem.get_attribute("src") or 
                              img_elem.get_attribute("data-src") or 
                              img_elem.get_attribute("data-original") or
                              img_elem.get_attribute("data-large"))
                    
                    if img_url and img_url not in ['', 'about:blank']:
                        # Xử lý URL ảnh
                        if img_url.startswith('//'):
                            img_url = 'https:' + img_url
                        elif img_url.startswith('/'):
                            img_url = 'https:' + img_url  # Tiki thường dùng //
                        
                        if img_url.startswith('http'):
                            # Loại bỏ ảnh không phải sản phẩm
                            if any(x in img_url.lower() for x in ['icon', 'logo', 'banner', 'sprites', 'placeholder', 'loading', 'avatar', 'badge']):
                                continue
                            
                            # Loại bỏ ảnh quá nhỏ
                            if any(x in img_url for x in ['50x50', '64x64', '80x80', '100x100']):
                                continue
                            
                            # Cải thiện URL để lấy ảnh chất lượng cao hơn
                            enhanced_url = enhance_thumbnail_url(img_url)
                            
                            # Kiểm tra xem có phải ảnh sản phẩm không
                            if any(keyword in enhanced_url for keyword in ['product', 'sp', 'cdn.tiki', 'images.tiki']):
                                if enhanced_url not in all_images:
                                    all_images.add(enhanced_url)
                                    print(f"     ✅ Đã thêm ảnh từ thẻ img: {os.path.basename(enhanced_url)}")
                except Exception as e:
                    continue
        except Exception as e:
            print(f"   ⚠️ Lỗi khi lấy ảnh từ thẻ img: {e}")
        
        # PHƯƠNG PHÁP 2: Tìm ảnh trong các gallery và slider đặc biệt của Tiki
        gallery_selectors = [
            ".webpager__slide__img",
            ".product-image",
            ".picture-box__img",
            ".group-image",
            ".image-item",
            "[class*='gallery'] img",
            "[class*='slide'] img",
            "[class*='image'] img"
        ]
        
        for gallery_selector in gallery_selectors:
            try:
                galleries = detail_driver.find_elements(By.CSS_SELECTOR, gallery_selector)
                for gallery in galleries:
                    try:
                        img_url = (gallery.get_attribute("src") or 
                                  gallery.get_attribute("data-src") or 
                                  gallery.get_attribute("data-original"))
                        if img_url:
                            if img_url.startswith('//'):
                                img_url = 'https:' + img_url
                            elif img_url.startswith('/'):
                                img_url = 'https:' + img_url
                            
                            if img_url.startswith('http') and img_url not in all_images:
                                enhanced_url = enhance_thumbnail_url(img_url)
                                if any(keyword in enhanced_url for keyword in ['product', 'sp', 'cdn.tiki']):
                                    all_images.add(enhanced_url)
                                    print(f"     🖼️ Đã thêm ảnh từ gallery: {os.path.basename(enhanced_url)}")
                    except:
                        continue
            except:
                continue
        
        # PHƯƠNG PHÁP 3: Tìm ảnh trong các thẻ div có background-image
        try:
            div_elements = detail_driver.find_elements(By.CSS_SELECTOR, "div[style*='background-image']")
            for div_elem in div_elements:
                try:
                    style = div_elem.get_attribute('style')
                    url_match = re.search(r'url\(["\']?(.*?)["\']?\)', style)
                    if url_match:
                        img_url = url_match.group(1)
                        if img_url.startswith('//'):
                            img_url = 'https:' + img_url
                        elif img_url.startswith('/'):
                            img_url = 'https:' + img_url
                        
                        if img_url.startswith('http') and img_url not in all_images:
                            enhanced_url = enhance_thumbnail_url(img_url)
                            if any(keyword in enhanced_url for keyword in ['product', 'sp', 'cdn.tiki']):
                                all_images.add(enhanced_url)
                                print(f"     🎨 Đã thêm ảnh từ background: {os.path.basename(enhanced_url)}")
                except:
                    continue
        except:
            pass
        
        # PHƯƠNG PHÁP 4: Tìm ảnh trong mô tả sản phẩm
        try:
            content_areas = detail_driver.find_elements(By.CSS_SELECTOR, ".content, .description, .product-description, .top-feature-item")
            for content in content_areas:
                images = content.find_elements(By.TAG_NAME, "img")
                for img_elem in images:
                    try:
                        img_url = img_elem.get_attribute("src") or img_elem.get_attribute("data-src")
                        if img_url:
                            if img_url.startswith('//'):
                                img_url = 'https:' + img_url
                            elif img_url.startswith('/'):
                                img_url = 'https:' + img_url
                            
                            if img_url.startswith('http') and img_url not in all_images:
                                enhanced_url = enhance_thumbnail_url(img_url)
                                if any(keyword in enhanced_url for keyword in ['product', 'sp', 'cdn.tiki']):
                                    all_images.add(enhanced_url)
                                    print(f"     📝 Đã thêm ảnh từ nội dung: {os.path.basename(enhanced_url)}")
                    except:
                        continue
        except:
            pass
        
        # Lọc và sắp xếp ảnh
        detail_images = []
        for img_url in all_images:
            # Kiểm tra xem có phải là ảnh sản phẩm không
            if (any(keyword in img_url.lower() for keyword in ['product', 'sp', 'sofa', 'giuong', 'tu', 'ban', 'ke', 'cdn.tiki', 'images.tiki']) and
                not any(keyword in img_url.lower() for keyword in ['icon', 'logo', 'banner'])):
                detail_images.append(img_url)
        
        # Giới hạn số lượng ảnh (tránh quá nhiều)
        detail_images = detail_images[:25]
        product_details["detail_images"] = detail_images
        
        print(f"   📷 Đã thu thập được {len(detail_images)} ảnh chi tiết từ trang sản phẩm Tiki")
        
        # In danh sách ảnh đã thu thập
        for i, img_url in enumerate(detail_images[:5]):  # Hiển thị 5 ảnh đầu
            print(f"     {i+1}. {os.path.basename(img_url)}")
        if len(detail_images) > 5:
            print(f"     ... và {len(detail_images) - 5} ảnh khác")
        
        return product_details
        
    except Exception as e:
        print(f"❌ Lỗi khi lấy chi tiết sản phẩm Tiki: {e}")
        import traceback
        traceback.print_exc()
        return None

# ================== CÁC URL CATEGORY TIKI ==================
TIKI_CATEGORY_URLS = {
    "cabinet": [
        "https://tiki.vn/search?page=3&q=t%E1%BB%A7",
        "https://tiki.vn/search?page=4&q=t%E1%BB%A7%20b%E1%BA%BFp",
        "https://tiki.vn/search?page=3&q=t%E1%BB%A7%20gi%C3%A0y",
       
    ],
    "bed": [
        "https://tiki.vn/search?page=3&q=gi%C6%B0%E1%BB%9Dng"
    ],
    "shelf": [
        "https://tiki.vn/search?page=3&q=k%E1%BB%87"
    ],
    "table": [
        "https://tiki.vn/search?page=3&q=b%C3%A0n%20%C4%91%C3%A1",
        "https://tiki.vn/search?page=3&q=b%C3%A0n%20g%E1%BB%97",
        "https://tiki.vn/search?page=3&q=b%C3%A0n%20l%C3%A0m%20vi%E1%BB%87c"
    ],
    "sofa": [
        "https://tiki.vn/search?page=3&q=sofa"
    ],
    "scissors": [
       " https://tiki.vn/search?q=k%C3%A9o%20c%E1%BA%AFt%20th%E1%BB%8Bt%20g%C3%A0&page=2"
    ],
    "dishwasher": [
        "https://tiki.vn/search?page=3&q=m%C3%A1y%20r%E1%BB%ADa%20ch%C3%A9n"
    ],
    "toaster": [
        "https://tiki.vn/search?page=3&q=m%C3%A1y%20n%C6%B0%E1%BB%9Bng%20b%C3%A1nh%20m%C3%AC"
    ]
}

# ================== Crawl Tiki ==================
# Lấy số thứ tự hiện tại
current_index = get_current_index()
print(f"📊 Số thứ tự bắt đầu: {current_index}")

# Đảm bảo thư mục base tồn tại
os.makedirs(BASE_DATA_DIR, exist_ok=True)

all_products_data = []
all_metadata = []
success_count = 0

# Crawl từng category
for category_en, urls in TIKI_CATEGORY_URLS.items():
    print(f"\n{'='*50}")
    print(f"🔄 ĐANG CRAWL CATEGORY: {category_en.upper()}")
    print(f"📦 Số lượng URL: {len(urls)}")
    print(f"{'='*50}")
    
    # Tạo thư mục category
    category_dir = ensure_category_directory(category_en)
    if not category_dir:
        print(f"❌ Không thể tạo thư mục cho category {category_en}")
        continue
    
    category_products_data = []
    category_metadata = []
    
    for url_idx, url in enumerate(urls, 1):
        print(f"\n🌐 Đang mở trang {url_idx}/{len(urls)}: {url}")
        try:
            driver.get(url)
            time.sleep(random.randint(5, 10))

            # Scroll để load sản phẩm
            print("📜 Đang scroll để load sản phẩm...")
            for i in range(3):
                driver.execute_script("window.scrollBy(0, 1500);")
                time.sleep(2)

            # Chờ sản phẩm xuất hiện
            product_elements = wait_for_products_tiki(driver, 30)
            
            if not product_elements:
                print("❌ Không tìm thấy sản phẩm nào trên trang này")
                continue

            print(f"🔍 Tìm thấy {len(product_elements)} phần tử sản phẩm")

            # Lấy thông tin sản phẩm từ trang danh sách
            product_links = []
            product_titles = []
            product_prices = []
            product_images = []

            for product_elem in product_elements:
                try:
                    # Lấy link sản phẩm
                    link = product_elem.get_attribute('href')
                    if link and '.html' in link and 'tiki.vn' in link:
                        product_links.append(link)
                    
                    # Lấy tên sản phẩm
                    try:
                        title_elem = product_elem.find_element(By.CSS_SELECTOR, ".name, .title, h3, [class*='name'], [class*='title']")
                        title = title_elem.text.strip()
                        product_titles.append(title)
                    except:
                        product_titles.append("")
                    
                    # Lấy giá
                    try:
                        price_elem = product_elem.find_element(By.CSS_SELECTOR, ".price, .final-price, [class*='price']")
                        price = price_elem.text.strip()
                        product_prices.append(price)
                    except:
                        product_prices.append("")
                    
                    # Lấy ảnh thumbnail
                    try:
                        img_elem = product_elem.find_element(By.CSS_SELECTOR, "img")
                        img_url = img_elem.get_attribute("src") or img_elem.get_attribute("data-src")
                        if img_url:
                            enhanced_url = enhance_thumbnail_url(img_url)
                            product_images.append(enhanced_url)
                        else:
                            product_images.append("")
                    except:
                        product_images.append("")
                        
                except Exception as e:
                    continue

            print(f"✅ Đã thu thập được {len(product_links)} sản phẩm từ trang")

            # Xử lý từng sản phẩm trong category này
            for idx, (product_link, title, price, img) in enumerate(zip(product_links, product_titles, product_prices, product_images), start=1):
                if not title or not product_link:
                    continue

                # Tính số thứ tự mới
                product_index = current_index + len(all_products_data) + 1
                print(f"\n🔍 Đang xử lý sản phẩm {idx}/{len(product_links)}: {title[:50]}...")
                
                # Lấy thông tin chi tiết từ trang sản phẩm
                details = get_all_product_images_tiki(product_link, product_index, title)
                
                # Tạo dữ liệu sản phẩm
                product_data = {
                    "index_": product_index,
                    "title": title,
                    "price": price,
                    "link_item": product_link,
                    "image_url": img,
                    "category": category_en,
                    "crawl_time": time.strftime("%Y-%m-%d %H:%M:%S"),
                    "source": "tiki"
                }
                
                # Thêm thông tin chi tiết nếu có
                if details:
                    product_data.update(details)
                    success_count += 1
                
                product_metadata_list = []
                
                # Tải và lưu ảnh thumbnail - PHÓNG TO LÊN 500x500 - THÊM TITLE VÀO METADATA
                if img:
                    metadata_thumb = download_and_save_image_png(
                        img, 
                        category_dir, 
                        "thumbnail", 
                        "tiki",
                        category_en,
                        product_index,
                        title,  # THÊM TITLE VÀO ĐÂY
                        resize_to_500=True
                    )
                    if metadata_thumb:
                        product_metadata_list.append(metadata_thumb)
                        print(f"   ✅ Đã lưu ảnh thumbnail đã phóng to 500x500")
                
                # Tải và lưu TOÀN BỘ ảnh chi tiết - PHÓNG TO LÊN 500x500 - THÊM TITLE VÀO METADATA
                if details and "detail_images" in details:
                    print(f"   🖼️ Đang lưu {len(details['detail_images'])} ảnh chi tiết...")
                    for img_idx, detail_img in enumerate(details["detail_images"]):
                        metadata_detail = download_and_save_image_png(
                            detail_img,
                            category_dir,
                            f"detail_{img_idx+1:02d}",
                            "tiki",
                            category_en,
                            product_index,
                            title,  # THÊM TITLE VÀO ĐÂY
                            resize_to_500=True
                        )
                        if metadata_detail:
                            product_metadata_list.append(metadata_detail)
                    
                    print(f"   ✅ Đã lưu {len([m for m in product_metadata_list if m])} ảnh đã phóng to 500x500")
                
                # Thêm metadata vào danh sách
                all_metadata.extend(product_metadata_list)
                category_metadata.extend(product_metadata_list)
                category_products_data.append(product_data)
                all_products_data.append(product_data)
                
                producer.send('lazada-topic', value=product_data)
                
                # Cập nhật số thứ tự sau mỗi sản phẩm
                update_current_index(product_index)
                
                print(f"✅ Đã xử lý sản phẩm {product_index}: {title[:30]}...")
                print(f"   📁 Category: {category_en}")
                print(f"   📷 Ảnh đã lưu: {len(product_metadata_list)} (đã phóng to 500x500, định dạng PNG)")
                print(f"   📝 Title trong metadata: {title[:50]}...")
                
                # Lưu tiến trình sau mỗi 2 sản phẩm
                if len(category_products_data) % 2 == 0:
                    save_progress(all_products_data, "tiki")
                    save_metadata(category_metadata, category_dir)
                    category_metadata = []  # Reset metadata tạm thời
                
                # Nghỉ giữa các request
                time.sleep(random.randint(3, 6))
                
                # Giới hạn số sản phẩm mỗi URL
                if len([p for p in category_products_data if p.get("link_item", "").startswith(url.split('?')[0])]) >= 5:
                    print(f"⚠️ Đã đạt giới hạn 5 sản phẩm cho URL này")
                    break

            # Lưu metadata còn lại cho category này
            if category_metadata:
                save_metadata(category_metadata, category_dir)
                print(f"💾 Đã lưu {len(category_metadata)} metadata cho category {category_en}")

        except Exception as e:
            print(f"❌ Lỗi khi crawl URL {url}: {e}")
            continue

# Cập nhật số thứ tự cuối cùng
if all_products_data:
    final_index = all_products_data[-1]["index_"]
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
with open("tiki_products_final.json", "w", encoding="utf-8") as f:
    json.dump(all_products_data, f, ensure_ascii=False, indent=4)

save_progress(all_products_data, "tiki")

driver.quit()
detail_driver.quit()

print(f"\n🎉 HOÀN THÀNH CRAWL TIKI!")
print(f"📊 THỐNG KÊ TỔNG QUÁT:")
print(f"   • Tổng sản phẩm đã crawl: {len(all_products_data)}")
print(f"   • Tổng ảnh đã lưu: {len(all_metadata)}")
print(f"   • Định dạng ảnh: PNG (chất lượng cao)")
print(f"   • Kích thước ảnh: 500x500 (đã phóng to)")
print(f"   • Categories đã xử lý: {len(categories_processed)}")
print(f"   • Số thứ tự kết thúc: {get_current_index()}")
print(f"   • Dữ liệu lưu tại: {BASE_DATA_DIR}")
print(f"\n📁 CHI TIẾT CATEGORIES:")
for category in categories_processed:
    category_count = len([p for p in all_products_data if p.get("category") == category])
    image_count = len([m for m in all_metadata if m.get("category") == category])
    print(f"   • {category}: {category_count} sản phẩm, {image_count} ảnh PNG 500x500")