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
        print(f" Đã cập nhật số thứ tự: {index}")
    except Exception as e:
        print(f"Lỗi khi cập nhật số thứ tự: {e}")

def ensure_category_directory(category_en):
    """Đảm bảo thư mục category tồn tại"""
    try:
        category_dir = os.path.join(BASE_DATA_DIR, category_en)
        os.makedirs(category_dir, exist_ok=True)
        return category_dir
    except Exception as e:
        print(f" Lỗi khi tạo thư mục category: {e}")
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
        print(f" Lỗi khi lấy thông tin ảnh {img_url}: {e}")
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
            print(f"    Đã phóng to ảnh từ {original_width}x{original_height} lên {target_size[0]}x{target_size[1]}")
            return resized_img
        else:
            # Nếu ảnh đã đủ lớn, giữ nguyên
            return pil_img
            
    except Exception as e:
        print(f" Lỗi khi phóng to ảnh: {e}")
        return pil_img

def download_and_save_image_png(img_url, category_dir, image_name, source, category_en, product_index, resize_to_500=True):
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
        
        print(f"    Đã lưu ảnh PNG: {safe_image_name}.png ({size_image})")
        return metadata
        
    except Exception as e:
        print(f" Lỗi khi tải và lưu ảnh {img_url}: {e}")
        return None

def enhance_thumbnail_url(thumbnail_url):
    """Cải thiện URL thumbnail để lấy ảnh chất lượng cao hơn"""
    if not thumbnail_url:
        return thumbnail_url
    
    try:
        # Các pattern để cải thiện URL thumbnail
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
            # Ducloi specific patterns
            (r'thumb/', ''),
            (r'/1/', '/'),
            (r'_thumb', ''),
            (r'_small', ''),
            (r'_mini', ''),
            # Thay thế chất lượng thấp bằng chất lượng cao
            (r'q=50', 'q=95'),
            (r'quality=50', 'quality=95'),
            (r'compression=low', 'compression=high')
        ]
        
        enhanced_url = thumbnail_url
        for pattern, replacement in enhancements:
            enhanced_url = re.sub(pattern, replacement, enhanced_url)
        
        if enhanced_url != thumbnail_url:
            print(f"    Cải thiện URL: {thumbnail_url[:80]}... -> {enhanced_url[:80]}...")
        
        return enhanced_url
        
    except Exception as e:
        print(f" Lỗi khi cải thiện URL thumbnail: {e}")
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
        
        print(f" Đã lưu {len(metadata_list)} metadata vào {metadata_file}")
        return True
        
    except Exception as e:
        print(f" Lỗi khi lưu metadata: {e}")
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
        print(f" Đã lưu tiến trình {source} - Sản phẩm: {len(data)}")
    except Exception as e:
        print(f" Lỗi khi lưu tiến trình: {e}")

def wait_for_products(driver, timeout=30):
    """Chờ sản phẩm xuất hiện với nhiều phương pháp"""
    print(" Đang chờ sản phẩm xuất hiện...")
    
    # Phương pháp 1: Thử nhiều selector
    selectors = [
        ".product-item",
        ".item-product",
        ".product",
        ".products .item", 
        ".product-list .item",
        ".item[class*='product']",
        "[class*='product-item']",
        ".cate-pro-list .item",
        ".list-products .item"
    ]
    
    for selector in selectors:
        try:
            elements = WebDriverWait(driver, 5).until(
                EC.presence_of_all_elements_located((By.CSS_SELECTOR, selector))
            )
            if elements:
                print(f"Tìm thấy {len(elements)} sản phẩm với: {selector}")
                return elements
        except:
            continue
    
    # Phương pháp 2: Tìm tất cả div có class chứa từ khóa
    try:
        all_divs = driver.find_elements(By.CSS_SELECTOR, "div[class]")
        product_divs = []
        for div in all_divs:
            class_name = div.get_attribute("class").lower()
            if any(keyword in class_name for keyword in ['product', 'item', 'prod', 'sp']):
                # Kiểm tra xem có chứa ảnh và tên không
                try:
                    has_img = div.find_elements(By.TAG_NAME, "img")
                    has_name = div.find_elements(By.CSS_SELECTOR, "h1, h2, h3, h4, .name, .title")
                    if has_img or has_name:
                        product_divs.append(div)
                except:
                    continue
        
        if product_divs:
            print(f"Tìm thấy {len(product_divs)} sản phẩm bằng phương pháp tìm kiếm class")
            return product_divs
    except Exception as e:
        print(f" Lỗi khi tìm sản phẩm bằng class: {e}")
    
    # Phương pháp 3: Tìm theo cấu trúc thông thường
    try:
        common_elements = driver.find_elements(By.CSS_SELECTOR, "div.col, div.item, div.product, li.item, li.product")
        if common_elements:
            print(f" Tìm thấy {len(common_elements)} phần tử tiềm năng")
            return common_elements
    except:
        pass
    
    print(" Không tìm thấy sản phẩm nào")
    return []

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

def get_thumbnail_with_xpath_ducloi(product_elem):
    """Lấy ảnh thumbnail bằng XPath cho Ducloi - PHIÊN BẢN NÂNG CẤP"""
    try:
        # Các XPath pattern để tìm ảnh thumbnail chất lượng cao
        xpath_patterns = [
            # Ưu tiên các ảnh lớn, chất lượng cao
            ".//img[contains(@src, 'upload') and not(contains(@src, 'thumb'))]",
            ".//img[contains(@src, 'product') and not(contains(@src, 'thumb'))]",
            ".//img[contains(@src, 'sp') and not(contains(@src, 'thumb'))]",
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
                                img_url = 'https://ducloi.com.vn' + img_url
                            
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
                                
                                print(f"    Tìm thấy ảnh thumbnail chất lượng cao bằng XPath: {os.path.basename(img_url)}")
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
                            img_url = 'https://ducloi.com.vn' + img_url
                        
                        if img_url.startswith('http') and any(x in img_url.lower() for x in ['product', 'sp', 'giuong', 'upload']):
                            return img_url
                except:
                    continue
        except:
            pass
        
        return ""
        
    except Exception as e:
        print(f"    Lỗi khi lấy ảnh thumbnail bằng XPath: {e}")
        return ""

def get_all_product_images_ducloi(product_link, product_index, product_title):
    """Lấy TOÀN BỘ ảnh từ trang chi tiết sản phẩm Ducloi - PHIÊN BẢN MỚI TỐI ƯU"""
    if not product_link:
        return None
        
    try:
        print(f"    Đang vào trang chi tiết để lấy TOÀN BỘ ảnh...")
        detail_driver.get(product_link)
        time.sleep(4)  # Tăng thời gian chờ để trang load hoàn toàn
        
        product_details = {}
        
        # Lấy tên sản phẩm chi tiết
        try:
            name_selectors = [
                "h1.title", "h1.product-title", "h1", 
                ".product-name h1", ".product-detail h1", ".product-info h1"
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
                ".product-description", ".description", ".content", 
                ".product-detail-content", ".detail-content"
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
        
        # ================== PHẦN QUAN TRỌNG: LẤY TOÀN BỘ ẢNH ==================
        print("   📸 Đang thu thập TOÀN BỘ ảnh từ trang chi tiết...")
        
        all_images = set()
        max_scroll_attempts = 5
        
        # Cuộn trang để load tất cả ảnh
        for i in range(max_scroll_attempts):
            try:
                detail_driver.execute_script("window.scrollTo(0, document.body.scrollHeight * %f);" % ((i + 1) / max_scroll_attempts))
                time.sleep(1.5)
            except:
                pass
        
        # PHƯƠNG PHÁP 1: Tìm tất cả thẻ img trong trang
        try:
            img_elements = detail_driver.find_elements(By.TAG_NAME, "img")
            print(f"    Tìm thấy {len(img_elements)} thẻ img trong trang")
            
            for img_elem in img_elements:
                try:
                    # Lấy URL ảnh từ nhiều thuộc tính khác nhau
                    img_url = (img_elem.get_attribute("src") or 
                              img_elem.get_attribute("data-src") or 
                              img_elem.get_attribute("data-original") or
                              img_elem.get_attribute("data-large") or
                              img_elem.get_attribute("data-lazy-src"))
                    
                    if img_url and img_url not in ['', 'about:blank']:
                        # Xử lý URL ảnh
                        if img_url.startswith('//'):
                            img_url = 'https:' + img_url
                        elif img_url.startswith('/'):
                            img_url = 'https://ducloi.com.vn' + img_url
                        
                        if img_url.startswith('http'):
                            # Loại bỏ ảnh không phải sản phẩm
                            if any(x in img_url.lower() for x in ['icon', 'logo', 'banner', 'sprites', 'placeholder', 'loading', 'avatar']):
                                continue
                            
                            # Loại bỏ ảnh quá nhỏ
                            if any(x in img_url for x in ['50x50', '64x64', '80x80', '100x100']):
                                continue
                            
                            # Cải thiện URL để lấy ảnh chất lượng cao hơn
                            enhanced_url = enhance_thumbnail_url(img_url)
                            
                            if enhanced_url not in all_images:
                                all_images.add(enhanced_url)
                                print(f"     Đã thêm ảnh từ thẻ img: {os.path.basename(enhanced_url)}")
                except Exception as e:
                    continue
        except Exception as e:
            print(f"   Lỗi khi lấy ảnh từ thẻ img: {e}")
        
        # PHƯƠNG PHÁP 2: Tìm ảnh trong các gallery và slider
        gallery_selectors = [
            ".gallery", ".product-gallery", ".image-gallery",
            ".slider", ".product-slider", ".image-slider",
            ".carousel", ".product-carousel", 
            ".swiper-wrapper", ".owl-carousel",
            ".product-images", ".product-pictures"
        ]
        
        for gallery_selector in gallery_selectors:
            try:
                galleries = detail_driver.find_elements(By.CSS_SELECTOR, gallery_selector)
                for gallery in galleries:
                    images = gallery.find_elements(By.TAG_NAME, "img")
                    for img_elem in images:
                        try:
                            img_url = (img_elem.get_attribute("src") or 
                                      img_elem.get_attribute("data-src") or 
                                      img_elem.get_attribute("data-original"))
                            if img_url:
                                if img_url.startswith('//'):
                                    img_url = 'https:' + img_url
                                elif img_url.startswith('/'):
                                    img_url = 'https://ducloi.com.vn' + img_url
                                
                                if img_url.startswith('http') and img_url not in all_images:
                                    enhanced_url = enhance_thumbnail_url(img_url)
                                    all_images.add(enhanced_url)
                                    print(f"      Đã thêm ảnh từ gallery: {os.path.basename(enhanced_url)}")
                        except:
                            continue
            except:
                continue
        
        # PHƯƠNG PHÁP 3: Tìm ảnh trong các thẻ a (thường chứa ảnh lớn)
        try:
            link_elements = detail_driver.find_elements(By.CSS_SELECTOR, "a[href*='.jpg'], a[href*='.png'], a[href*='.jpeg']")
            for link_elem in link_elements:
                try:
                    href = link_elem.get_attribute('href')
                    if href and href not in all_images:
                        if href.startswith('//'):
                            href = 'https:' + href
                        elif href.startswith('/'):
                            href = 'https://ducloi.com.vn' + href
                        
                        if href.startswith('http') and any(ext in href.lower() for ext in ['.jpg', '.png', '.jpeg']):
                            enhanced_href = enhance_thumbnail_url(href)
                            all_images.add(enhanced_href)
                            print(f"     🔗 Đã thêm ảnh từ link: {os.path.basename(enhanced_href)}")
                except:
                    continue
        except:
            pass
        
        # PHƯƠNG PHÁP 4: Tìm ảnh trong nội dung mô tả
        try:
            content_areas = detail_driver.find_elements(By.CSS_SELECTOR, ".content, .description, .product-description, .detail-content")
            for content in content_areas:
                images = content.find_elements(By.TAG_NAME, "img")
                for img_elem in images:
                    try:
                        img_url = img_elem.get_attribute("src") or img_elem.get_attribute("data-src")
                        if img_url:
                            if img_url.startswith('//'):
                                img_url = 'https:' + img_url
                            elif img_url.startswith('/'):
                                img_url = 'https://ducloi.com.vn' + img_url
                            
                            if img_url.startswith('http') and img_url not in all_images:
                                enhanced_url = enhance_thumbnail_url(img_url)
                                all_images.add(enhanced_url)
                                print(f"      Đã thêm ảnh từ nội dung: {os.path.basename(enhanced_url)}")
                    except:
                        continue
        except:
            pass
        
        # Lọc và sắp xếp ảnh
        detail_images = []
        for img_url in all_images:
            # Kiểm tra xem có phải là ảnh sản phẩm không
            if (any(keyword in img_url.lower() for keyword in ['product', 'sp', 'giuong', 'sofa', 'ban', 'upload']) and
                not any(keyword in img_url.lower() for keyword in ['icon', 'logo', 'banner'])):
                detail_images.append(img_url)
        
        # Giới hạn số lượng ảnh (tránh quá nhiều)
        detail_images = detail_images[:30]
        product_details["detail_images"] = detail_images
        
        print(f"   📷 Đã thu thập được {len(detail_images)} ảnh chi tiết từ trang sản phẩm")
        
        # In danh sách ảnh đã thu thập
        for i, img_url in enumerate(detail_images[:5]):  # Hiển thị 5 ảnh đầu
            print(f"     {i+1}. {os.path.basename(img_url)}")
        if len(detail_images) > 5:
            print(f"     ... và {len(detail_images) - 5} ảnh khác")
        
        return product_details
        
    except Exception as e:
        print(f" Lỗi khi lấy chi tiết sản phẩm Ducloi: {e}")
        return None

# ================== Kết nối Kafka ==================
for _ in range(5):
    try:
        producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        print(" Kết nối Kafka thành công")
        break
    except NoBrokersAvailable:
        print(" Kafka chưa sẵn sàng, thử lại sau 5s...")
        time.sleep(5)
else:
    raise Exception(" Không thể kết nối Kafka")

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

# ================== Crawl Ducloi ==================
# Lấy số thứ tự hiện tại
current_index = get_current_index()
print(f"Số thứ tự bắt đầu: {current_index}")

# Đảm bảo thư mục base tồn tại
os.makedirs(BASE_DATA_DIR, exist_ok=True)

print(" Đang mở trang Ducloi...")
base_url = "https://ducloi.com.vn"
search_url = "https://ducloi.com.vn/tim-kiem.html/keyword=gi%C6%B0%E1%BB%9Dn&p=1"

driver.get(search_url)
time.sleep(random.randint(5, 10))

# Debug: lưu HTML để kiểm tra
with open("debug_page.html", "w", encoding="utf-8") as f:
    f.write(driver.page_source)
print(" Đã lưu HTML trang để debug")

# Debug: chụp ảnh màn hình
driver.save_screenshot("debug_screenshot.png")
print(" Đã chụp ảnh màn hình để debug")

# Kiểm tra title và URL
print(f" Title: {driver.title}")
print(f" URL: {driver.current_url}")

# Kiểm tra xem có nội dung nào không
body_text = driver.find_element(By.TAG_NAME, "body").text
print(f" Số ký tự trong body: {len(body_text)}")

print(" Đang scroll để load sản phẩm...")
for i in range(3):
    driver.execute_script("window.scrollBy(0, 1500);")
    time.sleep(2)

# Sử dụng hàm mới để tìm sản phẩm
product_elements = wait_for_products(driver, 30)

if not product_elements:
    print("Không tìm thấy sản phẩm, thoát chương trình")
    driver.quit()
    detail_driver.quit()
    exit()

print(f" Tìm thấy {len(product_elements)} sản phẩm trên Ducloi")

# Crawl dữ liệu cơ bản từ trang list
products_data = []
category_metadata_map = {}  # Dictionary để lưu metadata theo category

for idx, product_elem in enumerate(product_elements[:10]):  # Giới hạn 10 sản phẩm
    try:
        # Tính số thứ tự mới
        product_index = current_index + idx + 1
        
        # Lấy tên sản phẩm bằng XPath
        title = ""
        try:
            name_xpaths = [
                ".//h3",
                ".//h4", 
                ".//div[contains(@class, 'name')]",
                ".//div[contains(@class, 'title')]",
                ".//a[contains(@href, 'product')]"
            ]
            for xpath in name_xpaths:
                try:
                    name_elems = product_elem.find_elements(By.XPATH, xpath)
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
            print(f" Không lấy được tên sản phẩm {idx+1}, bỏ qua...")
            continue
        
        print(f"\n Đang xử lý sản phẩm {product_index}: {title[:50]}...")
        
        # Lấy link sản phẩm bằng XPath
        product_link = ""
        try:
            link_xpaths = [
                ".//a[contains(@href, 'product')]",
                ".//a[contains(@href, '.html')]",
                ".//a[@href]"
            ]
            for xpath in link_xpaths:
                try:
                    link_elems = product_elem.find_elements(By.XPATH, xpath)
                    for link_elem in link_elems:
                        href = link_elem.get_attribute("href")
                        if href and ('product' in href or '.html' in href):
                            if href.startswith('/'):
                                product_link = base_url + href
                            else:
                                product_link = href
                            break
                    if product_link:
                        break
                except:
                    continue
        except:
            pass
        
        # Lấy ảnh thumbnail BẰNG XPATH - PHIÊN BẢN NÂNG CẤP
        img_src = get_thumbnail_with_xpath_ducloi(product_elem)
        
        # Lấy giá bằng XPath
        original_price = ""
        sale_price = ""
        discount = ""
        
        try:
            price_xpaths = [
                ".//span[contains(@class, 'price')]",
                ".//div[contains(@class, 'price')]",
                ".//p[contains(@class, 'price')]",
                ".//span[contains(text(), '₫')]",
                ".//span[contains(text(), 'VNĐ')]"
            ]
            for xpath in price_xpaths:
                try:
                    price_elems = product_elem.find_elements(By.XPATH, xpath)
                    for price_elem in price_elems:
                        price_text = price_elem.text.strip()
                        if '₫' in price_text or 'VNĐ' in price_text or any(c.isdigit() for c in price_text):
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
                    if sale_price:
                        break
                except:
                    continue
        except:
            pass
        
        # Lấy thông tin chi tiết từ trang sản phẩm - SỬ DỤNG PHIÊN BẢN MỚI
        details = get_all_product_images_ducloi(product_link, product_index, title)
        
        # Xác định category (tiếng Anh)
        category_en = detect_category_from_title(title)
        
        # Tạo thư mục cho category
        category_dir = ensure_category_directory(category_en)
        if not category_dir:
            print(f" Không thể tạo thư mục cho category {category_en}")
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
            "source": "ducloi"
        }
        
        # Thêm thông tin chi tiết nếu có
        if details:
            product_data.update(details)
        
        product_metadata = []
        
        # Tải và lưu ảnh thumbnail - PHÓNG TO LÊN 500x500 VÀ LƯU PNG CHẤT LƯỢNG CAO
        if img_src:
            metadata_thumb = download_and_save_image_png(
                img_src, 
                category_dir, 
                "thumbnail", 
                "ducloi",
                category_en,
                product_index,
                resize_to_500=True
            )
            if metadata_thumb:
                product_metadata.append(metadata_thumb)
                print(f"    Đã lưu ảnh thumbnail đã phóng to 500x500")
        
        # Tải và lưu TOÀN BỘ ảnh chi tiết - PHÓNG TO LÊN 500x500 VÀ LƯU PNG CHẤT LƯỢNG CAO
        if details and "detail_images" in details:
            print(f"    Đang lưu {len(details['detail_images'])} ảnh chi tiết...")
            for img_idx, detail_img in enumerate(details["detail_images"]):
                metadata_detail = download_and_save_image_png(
                    detail_img,
                    category_dir,
                    f"detail_{img_idx+1:02d}",
                    "ducloi",
                    category_en,
                    product_index,
                    resize_to_500=True
                )
                if metadata_detail:
                    product_metadata.append(metadata_detail)
            print(f"   Đã lưu {len([m for m in product_metadata if m])} ảnh đã phóng to 500x500")
        
        # Thêm metadata vào dictionary theo category
        if category_en not in category_metadata_map:
            category_metadata_map[category_en] = []
        category_metadata_map[category_en].extend(product_metadata)
        
        products_data.append(product_data)
        producer.send('lazada-topic', value=product_data)
        
        # Cập nhật số thứ tự sau mỗi sản phẩm
        update_current_index(product_index)
        
        print(f" Đã gửi sản phẩm {product_index}: {title[:30]}...")
        print(f"    Category: {category_en}")
        print(f"    Giá: {sale_price} | Giá gốc: {original_price} | Giảm: {discount}")
        print(f"    Ảnh đã lưu: {len(product_metadata)} (đã phóng to 500x500, định dạng PNG chất lượng cao)")
        
        # Lưu tiến trình sau mỗi 2 sản phẩm
        if (idx + 1) % 2 == 0:
            save_progress(products_data, "ducloi")
            # Lưu metadata cho từng category
            for cat, meta_list in category_metadata_map.items():
                cat_dir = os.path.join(BASE_DATA_DIR, cat)
                if os.path.exists(cat_dir):
                    save_metadata(meta_list, cat_dir)
                    print(f" Đã lưu {len(meta_list)} metadata cho category {cat}")
        
        # Nghỉ giữa các request
        time.sleep(random.randint(2, 4))

    except Exception as e:
        print(f" Lỗi khi xử lý sản phẩm {idx+1}: {e}")
        continue

# Cập nhật số thứ tự cuối cùng
if products_data:
    final_index = products_data[-1]["index_"]
    update_current_index(final_index)

# Lưu metadata cuối cùng cho tất cả categories
for category_en, meta_list in category_metadata_map.items():
    category_dir = os.path.join(BASE_DATA_DIR, category_en)
    if os.path.exists(category_dir):
        save_metadata(meta_list, category_dir)
        print(f" Đã lưu {len(meta_list)} metadata cuối cùng cho category {category_en}")

producer.flush()

# Lưu dữ liệu cuối cùng
with open("ducloi_products_final.json", "w", encoding="utf-8") as f:
    json.dump(products_data, f, ensure_ascii=False, indent=4)

save_progress(products_data, "ducloi")

driver.quit()
detail_driver.quit()

print(f"\n HOÀN THÀNH CRAWL DUCLOI!")
print(f" Thống kê:")
print(f"   • Sản phẩm đã crawl: {len(products_data)}")
print(f"   • Categories: {len(category_metadata_map)}")
print(f"   • Định dạng ảnh: PNG (chất lượng cao)")
print(f"   • Kích thước ảnh: 500x500 (đã phóng to)")
print(f"   • Số thứ tự kết thúc: {get_current_index()}")
print(f"   • Dữ liệu lưu tại: {BASE_DATA_DIR}")
print(f"\n Chi tiết categories:")
for category_en, meta_list in category_metadata_map.items():
    product_count = len([p for p in products_data if p.get("category") == category_en])
    image_count = len(meta_list)
    print(f"   • {category_en}: {product_count} sản phẩm, {image_count} ảnh PNG 500x500 chất lượng cao")