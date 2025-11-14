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
from selenium.webdriver.common.action_chains import ActionChains
from PIL import Image, ImageOps
import io

# ================== Biến toàn cục ==================
CURRENT_INDEX_FILE = "current_product_index.txt"
BASE_DATA_DIR = "DATA/object_detection"
CATEGORY_EN = "dishwasher"  # Category cố định cho LG dishwasher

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
        print(f" Lỗi khi cập nhật số thứ tự: {e}")

def ensure_category_directory():
    """Đảm bảo thư mục dishwasher tồn tại"""
    try:
        category_dir = os.path.join(BASE_DATA_DIR, CATEGORY_EN)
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
        req = urllib.request.Request(img_url, headers={'User-Agent': 'Mozilla/5.0'})
        with urllib.request.urlopen(req) as response:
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

def download_and_save_image(img_url, category_dir, image_name, source, product_index, resize_to_500=True):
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
        safe_image_name = f"{CATEGORY_EN}_{product_index:04d}_{image_name}"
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
            "category": CATEGORY_EN,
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
        
        print(f"💾Đã lưu {len(metadata_list)} metadata vào {metadata_file}")
        return True
        
    except Exception as e:
        print(f" Lỗi khi lưu metadata: {e}")
        return False

def extract_product_info_from_link(link_element):
    """Trích xuất thông tin sản phẩm từ element link"""
    try:
        # Lấy URL sản phẩm
        product_url = link_element.get_attribute("href")
        if not product_url.startswith('http'):
            product_url = "https://www.lg.com" + product_url
        
        # Lấy tên sản phẩm từ thẻ span
        product_name = ""
        try:
            name_element = link_element.find_element(By.CSS_SELECTOR, "span.font-w-normal-32")
            product_name = name_element.text.strip()
        except:
            try:
                name_element = link_element.find_element(By.TAG_NAME, "span")
                product_name = name_element.text.strip()
            except:
                pass
        
        # Lấy ảnh thumbnail
        thumbnail_url = ""
        try:
            img_element = link_element.find_element(By.CSS_SELECTOR, "img.cmp-image__image")
            thumbnail_url = img_element.get_attribute("src")
            if thumbnail_url and not thumbnail_url.startswith('http'):
                thumbnail_url = "https://www.lg.com" + thumbnail_url
        except:
            pass
        
        return {
            "url": product_url,
            "name": product_name,
            "thumbnail": thumbnail_url
        }
        
    except Exception as e:
        print(f" Lỗi khi trích xuất thông tin sản phẩm: {e}")
        return None

def get_lg_product_details(product_url, product_index, product_name):
    """Lấy thông tin chi tiết và ảnh từ trang sản phẩm LG"""
    try:
        print(f"    Đang vào trang chi tiết LG: {product_url}")
        
        # Sử dụng detail_driver để vào trang chi tiết
        detail_driver.get(product_url)
        time.sleep(5)
        
        product_details = {
            "detailed_name": product_name,
            "description": "",
            "specifications": {},
            "detail_images": []
        }
        
        # Lấy mô tả sản phẩm
        try:
            desc_elements = detail_driver.find_elements(By.XPATH, "//div[contains(@class, 'description')] | //div[contains(@class, 'product-desc')] | //p[contains(@class, 'desc')]")
            descriptions = [elem.text.strip() for elem in desc_elements if elem.text.strip()]
            if descriptions:
                product_details["description"] = " ".join(descriptions[:3])  # Lấy 3 mô tả đầu
        except:
            pass
        
        # Lấy thông số kỹ thuật
        try:
            spec_elements = detail_driver.find_elements(By.XPATH, "//table//tr | //dl | //div[contains(@class, 'spec')]//li")
            for spec in spec_elements:
                try:
                    # Thử nhiều cách để lấy key-value
                    cells = spec.find_elements(By.TAG_NAME, "td")
                    if len(cells) >= 2:
                        key = cells[0].text.strip()
                        value = cells[1].text.strip()
                        if key and value:
                            product_details["specifications"][key] = value
                    
                    # Thử với dt/dd
                    dt_elements = spec.find_elements(By.TAG_NAME, "dt")
                    dd_elements = spec.find_elements(By.TAG_NAME, "dd")
                    if dt_elements and dd_elements:
                        key = dt_elements[0].text.strip()
                        value = dd_elements[0].text.strip()
                        if key and value:
                            product_details["specifications"][key] = value
                except:
                    continue
        except:
            pass
        
        # TÌM VÀ LẤY TẤT CẢ ẢNH CHẤT LƯỢNG CAO
        all_images = set()
        
        # Các XPath pattern để tìm ảnh chất lượng cao trên LG
        xpath_patterns = [
            # Ảnh sản phẩm chính
            "//img[contains(@class, 'product-image')]",
            "//img[contains(@class, 'main-image')]",
            "//img[contains(@class, 'gallery-image')]",
            "//img[contains(@src, 'content/dam')]",
            
            # Ảnh trong gallery
            "//div[contains(@class, 'gallery')]//img",
            "//div[contains(@class, 'slider')]//img",
            "//div[contains(@class, 'carousel')]//img",
            
            # Ảnh có chất lượng cao
            "//img[contains(@src, '.jpg') and (contains(@src, '800x800') or contains(@src, '1000x1000') or contains(@src, '1200x1200'))]",
            "//img[contains(@data-src, '.jpg') and (contains(@data-src, '800x800') or contains(@data-src, '1000x1000'))]",
            
            # Ảnh trong mô tả
            "//div[contains(@class, 'product-detail')]//img",
            "//div[contains(@class, 'content')]//img[contains(@src, '.jpg')]",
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
                            'data-src', 
                            'src',
                            'data-original',
                            'data-zoom-src'
                        ]
                        
                        for attr in attributes_to_try:
                            try:
                                url = img_elem.get_attribute(attr)
                                if url and (url.startswith('http') or url.startswith('//')):
                                    if url.startswith('//'):
                                        url = 'https:' + url
                                    
                                    if any(ext in url.lower() for ext in ['.jpg', '.jpeg', '.png', '.webp']):
                                        # Ưu tiên ảnh có kích thước lớn
                                        if any(size in url for size in ['800x800', '1000x1000', '1200x1200', '450x450']):
                                            img_url = url
                                            break
                                        elif not img_url:  # Chỉ set nếu chưa có URL nào
                                            img_url = url
                            except:
                                continue
                        
                        if img_url and img_url.startswith('http'):
                            # Chuẩn hóa URL ảnh
                            if '//content/dam/' in img_url:
                                # URL của LG thường có dạng này, có thể cải thiện chất lượng
                                if '_165x165.' in img_url:
                                    img_url = img_url.replace('_165x165.', '_450x450.')
                                elif 'thum-165x165' in img_url:
                                    img_url = img_url.replace('thum-165x165', '450x450')
                            
                            # Loại bỏ các ảnh icon, logo, thumbnail nhỏ
                            skip_patterns = [
                                'logo', 'icon', 'sprites', 'placeholder',
                                '50x50', '64x64', '80x80', '100x100',
                                'thumbnail', 'thumb', 'small', 'tiny'
                            ]
                            
                            if any(pattern in img_url.lower() for pattern in skip_patterns):
                                continue
                            
                            if img_url not in all_images:
                                all_images.add(img_url)
                                print(f"   📸 Tìm thấy ảnh: {img_url[:80]}...")
                                
                    except Exception as img_e:
                        continue
                        
            except Exception as xpath_e:
                continue
        
        # Thử click qua các tab/image slider để load thêm ảnh
        try:
            print("    Đang thử click qua các tab ảnh...")
            # Tìm các nút next/previous trong gallery
            next_buttons = detail_driver.find_elements(By.XPATH, "//button[contains(@class, 'next')] | //button[contains(@class, 'swiper-next')] | //span[contains(@class, 'next')]")
            
            for i in range(min(3, len(next_buttons))):  # Click tối đa 3 lần
                try:
                    next_buttons[i].click()
                    time.sleep(2)
                    # Sau khi click, tìm thêm ảnh mới
                    new_imgs = detail_driver.find_elements(By.XPATH, "//img[contains(@src, '.jpg') or contains(@data-src, '.jpg')]")
                    for img_elem in new_imgs:
                        try:
                            url = img_elem.get_attribute('src') or img_elem.get_attribute('data-src')
                            if url and url.startswith('http') and url not in all_images:
                                all_images.add(url)
                                print(f"    Ảnh mới từ click: {url[:80]}...")
                        except:
                            continue
                except:
                    break
        except:
            pass
        
        # Lọc và sắp xếp ảnh (ưu tiên ảnh lớn)
        filtered_images = []
        for img_url in all_images:
            # Bỏ qua ảnh quá nhỏ
            if any(size in img_url for size in ['50x50', '64x64', '80x80', '100x100']):
                continue
            filtered_images.append(img_url)
        
        # Ưu tiên ảnh có kích thước lớn hơn
        def get_image_priority(img_url):
            if '1200x1200' in img_url:
                return 1
            elif '1000x1000' in img_url:
                return 2
            elif '800x800' in img_url:
                return 3
            elif '450x450' in img_url:
                return 4
            else:
                return 5
        
        filtered_images.sort(key=get_image_priority)
        product_details["detail_images"] = filtered_images[:15]  # Giới hạn 15 ảnh tốt nhất
        
        print(f"    Lấy được {len(product_details['detail_images'])} ảnh chất lượng cao từ LG")
        
        return product_details
        
    except Exception as e:
        print(f" Lỗi khi lấy chi tiết sản phẩm LG: {e}")
        import traceback
        traceback.print_exc()
        return None

def crawl_lg_dishwashers():
    """Crawl sản phẩm máy rửa chén từ LG"""
    # Lấy số thứ tự hiện tại
    current_index = get_current_index()
    print(f" Số thứ tự bắt đầu: {current_index}")
    
    # Đảm bảo thư mục tồn tại
    category_dir = ensure_category_directory()
    if not category_dir:
        print(" Không thể tạo thư mục category")
        return
    
    # URL tìm kiếm máy rửa chén LG
    search_url = "https://www.lg.com/vn/search/?search=máy+rửa+chén&tab=sản+phẩm"
    
    print(f" Đang mở trang tìm kiếm LG: {search_url}")
    
    try:
        driver.get(search_url)
        time.sleep(5)
        
        # Scroll để load toàn bộ trang
        print(" Đang scroll để load sản phẩm...")
        for i in range(3):
            driver.execute_script("window.scrollBy(0, 1000);")
            time.sleep(2)
        
        # Tìm tất cả các link sản phẩm
        print(" Đang tìm sản phẩm...")
        
        # Các selector có thể cho sản phẩm LG
        product_selectors = [
            "a[href*='/vn/']",  # Link chứa /vn/
            ".product-item a",
            ".result-item a", 
            "a[class*='product']",
            "a[href*='dishwasher']",
            "a[href*='may-rua-chen']"
        ]
        
        product_links = []
        for selector in product_selectors:
            try:
                links = driver.find_elements(By.CSS_SELECTOR, selector)
                for link in links:
                    try:
                        href = link.get_attribute("href")
                        if href and ("dishwasher" in href.lower() or "may-rua-chen" in href.lower() or "product" in href.lower()):
                            product_info = extract_product_info_from_link(link)
                            if product_info and product_info["name"]:
                                product_links.append(product_info)
                                print(f"    Tìm thấy: {product_info['name'][:50]}...")
                    except:
                        continue
                if product_links:
                    break
            except:
                continue
        
        # Nếu không tìm thấy bằng CSS selector, thử XPath
        if not product_links:
            print(" Thử tìm bằng XPath...")
            xpath_patterns = [
                "//a[contains(@href, 'dishwasher') or contains(@href, 'may-rua-chen')]",
                "//a[contains(@class, 'product')]",
                "//a[.//span[contains(@class, 'font-w-normal-32')]]"
            ]
            
            for xpath in xpath_patterns:
                try:
                    links = driver.find_elements(By.XPATH, xpath)
                    for link in links:
                        try:
                            product_info = extract_product_info_from_link(link)
                            if product_info and product_info["name"]:
                                product_links.append(product_info)
                                print(f"    Tìm thấy: {product_info['name'][:50]}...")
                        except:
                            continue
                    if product_links:
                        break
                except:
                    continue
        
        if not product_links:
            print(" Không tìm thấy sản phẩm nào!")
            return
        
        print(f" Tìm thấy {len(product_links)} sản phẩm máy rửa chén LG")
        
        all_products_data = []
        all_metadata_list = []
        
        # Xử lý từng sản phẩm
        for i, product_info in enumerate(product_links, 1):
            product_index = current_index + i
            print(f"\n{'='*60}")
            print(f" ĐANG XỬ LÝ SẢN PHẨM {i}/{len(product_links)}: {product_info['name'][:60]}...")
            print(f"{'='*60}")
            
            # Lấy thông tin chi tiết từ trang sản phẩm
            details = get_lg_product_details(product_info["url"], product_index, product_info["name"])
            
            # Tạo dữ liệu sản phẩm
            product_data = {
                "index_": product_index,
                "title": product_info["name"],
                "link_item": product_info["url"],
                "image_url": product_info["thumbnail"],
                "category": CATEGORY_EN,
                "crawl_time": time.strftime("%Y-%m-%d %H:%M:%S"),
                "source": "lg"
            }
            
            # Thêm thông tin chi tiết nếu có
            if details:
                product_data.update(details)
            
            # Tải và lưu ảnh
            product_metadata = []
            
            # Tải ảnh thumbnail
            if product_info["thumbnail"]:
                metadata_thumb = download_and_save_image(
                    product_info["thumbnail"], 
                    category_dir, 
                    "thumbnail", 
                    "lg",
                    product_index,
                    resize_to_500=True
                )
                if metadata_thumb:
                    product_metadata.append(metadata_thumb)
                    print(f"    Đã lưu ảnh thumbnail")
            
            # Tải ảnh chi tiết
            if details and "detail_images" in details:
                for img_idx, detail_img in enumerate(details["detail_images"]):
                    metadata_detail = download_and_save_image(
                        detail_img,
                        category_dir,
                        f"image_{img_idx+1:02d}",
                        "lg",
                        product_index,
                        resize_to_500=True
                    )
                    if metadata_detail:
                        product_metadata.append(metadata_detail)
                print(f"    Đã lưu {len([m for m in product_metadata if m]) - 1} ảnh chi tiết")
            
            # Thêm vào danh sách tổng
            all_products_data.append(product_data)
            all_metadata_list.extend(product_metadata)
            
            # Cập nhật số thứ tự
            update_current_index(product_index)
            
            # Lưu metadata sau mỗi sản phẩm
            if product_metadata:
                save_metadata(product_metadata, category_dir)
            
            # Nghỉ giữa các request
            time.sleep(random.randint(3, 6))
            
            # Giới hạn số sản phẩm nếu cần
            if i >= 10:  # Tối đa 10 sản phẩm
                print(" Đã đạt giới hạn 10 sản phẩm")
                break
        
        # Lưu dữ liệu cuối cùng
        with open("lg_dishwasher_products.json", "w", encoding="utf-8") as f:
            json.dump(all_products_data, f, ensure_ascii=False, indent=4)
        
        print(f"\n HOÀN THÀNH CRAWL LG DISHWASHER!")
        print(f" THỐNG KÊ:")
        print(f"   • Tổng sản phẩm: {len(all_products_data)}")
        print(f"   • Tổng ảnh đã lưu: {len(all_metadata_list)}")
        print(f"   • Category: {CATEGORY_EN}")
        print(f"   • Thư mục: {category_dir}")
        print(f"   • Số thứ tự kết thúc: {get_current_index()}")
        
        return all_products_data
        
    except Exception as e:
        print(f" Lỗi khi crawl LG: {e}")
        import traceback
        traceback.print_exc()
        return []

# ================== MAIN EXECUTION ==================
if __name__ == "__main__":
    # Setup Chrome drivers
    driver_path = r"D:\chromedriver-win64\chromedriver.exe"
    service = Service(driver_path)
    
    options = Options()
    options.add_argument("--disable-blink-features=AutomationControlled")
    options.add_experimental_option("excludeSwitches", ["enable-automation"])
    options.add_argument("--no-sandbox")
    options.add_argument("--disable-dev-shm-usage")
    options.add_argument("--user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")
    
    # Khởi tạo drivers
    driver = webdriver.Chrome(service=service, options=options)
    detail_driver = webdriver.Chrome(service=service, options=options)
    
    try:
        # Thực hiện crawl
        results = crawl_lg_dishwashers()
        
        # Lưu file tổng kết
        if results:
            summary = {
                "total_products": len(results),
                "total_images": sum(len(p.get("detail_images", [])) + (1 if p.get("image_url") else 0) for p in results),
                "crawl_time": time.strftime("%Y-%m-%d %H:%M:%S"),
                "category": CATEGORY_EN,
                "source": "lg"
            }
            
            with open("lg_crawl_summary.json", "w", encoding="utf-8") as f:
                json.dump(summary, f, ensure_ascii=False, indent=4)
            
            print(f"\n Đã lưu summary: lg_crawl_summary.json")
            print(f" Đã lưu chi tiết: lg_dishwasher_products.json")
    
    finally:
        # Đóng drivers
        driver.quit()
        detail_driver.quit()
        print("\n Đã đóng trình duyệt")