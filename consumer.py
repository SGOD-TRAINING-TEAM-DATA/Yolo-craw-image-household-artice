from kafka_fix import KafkaConsumer
from drive_uploader import upload_file, upload_directory, authenticate_drive, get_or_create_folderSS
import json
import os
import requests
import hashlib
import time
from urllib.parse import urlparse
from PIL import Image
import io

# ==================== CẤU HÌNH ====================
TOPICS = ["lazada-topic", "tiki-topic", "cellphone-topic", "tgdd-topic"]
BASE_DATA_DIR = "DATA/object_detection"
KAFKA_CONFIG = {
    'bootstrap_servers': ['localhost:9092'],
    'auto_offset_reset': 'earliest',
    'group_id': 'image-consumer-v2',
    'value_deserializer': lambda m: json.loads(m.decode('utf-8'))
}

# ==================== KHỞI TẠO ====================
def ensure_directory_structure(source):
    """Tạo cấu trúc thư mục cho từng source"""
    source_dir = os.path.join(BASE_DATA_DIR, source)
    images_dir = os.path.join(source_dir, "images")
    metadata_dir = os.path.join(source_dir, "metadata")
    
    os.makedirs(images_dir, exist_ok=True)
    os.makedirs(metadata_dir, exist_ok=True)
    
    return source_dir, images_dir, metadata_dir

# Tạo thư mục base
os.makedirs(BASE_DATA_DIR, exist_ok=True)

# ==================== THEO DÕI ĐÃ TẢI ====================
downloaded_urls = set()

def load_downloaded_urls():
    """Load danh sách URL đã tải từ file"""
    try:
        if os.path.exists("downloaded_urls.txt"):
            with open("downloaded_urls.txt", "r", encoding="utf-8") as f:
                return set(line.strip() for line in f if line.strip())
    except Exception as e:
        print(f" Error loading downloaded URLs: {e}")
    return set()

def save_downloaded_url(url):
    """Lưu URL đã tải vào file"""
    try:
        downloaded_urls.add(url)
        with open("downloaded_urls.txt", "a", encoding="utf-8") as f:
            f.write(url + "\n")
    except Exception as e:
        print(f" Error saving downloaded URL: {e}")

# Load URLs đã tải
downloaded_urls = load_downloaded_urls()
print(f" Loaded {len(downloaded_urls)} previously downloaded URLs")

# ==================== HÀM XỬ LÝ ẢNH ====================
def get_image_info(img_data):
    """Lấy thông tin kích thước và shape của ảnh"""
    try:
        img = Image.open(io.BytesIO(img_data))
        width, height = img.size
        size_image = f"({height}, {width})"
        
        # Xác định số chiều
        if img.mode == 'L':  # Grayscale
            shape_image = 2
        elif img.mode == 'RGB':  # Color
            shape_image = 3
        elif img.mode == 'RGBA':  # Color với alpha
            shape_image = 4
        else:
            shape_image = len(img.mode)
            
        return size_image, shape_image
    except Exception as e:
        print(f" Error getting image info: {e}")
        return None, None

def download_and_process_image(img_url, save_dir, filename_base, source):
    """Tải ảnh, xử lý và trả về metadata"""
    if not img_url or img_url in downloaded_urls:
        return None
        
    try:
        # Tải ảnh
        response = requests.get(img_url, timeout=15, stream=True)
        if response.status_code != 200:
            print(f" HTTP {response.status_code} for {img_url}")
            return None
            
        img_data = response.content
        
        # Lấy thông tin ảnh
        size_image, shape_image = get_image_info(img_data)
        if not size_image:
            return None
            
        # Lưu ảnh
        file_extension = ".jpg"  # Mặc định jpg
        if ".png" in img_url.lower():
            file_extension = ".png"
            
        filename = f"{filename_base}{file_extension}"
        file_path = os.path.join(save_dir, filename)
        
        with open(file_path, "wb") as f:
            f.write(img_data)
            
        # Tạo metadata
        metadata = {
            "image_url": img_url,
            "source": source,
            "size_image": size_image,
            "shape_image": shape_image,
            "local_path": file_path,
            "saved_time": time.strftime("%Y-%m-%d %H:%M:%S"),
            "filename": filename
        }
        
        # Đánh dấu đã tải
        save_downloaded_url(img_url)
        
        print(f" Downloaded: {filename} ({size_image}, {shape_image}D)")
        return metadata
        
    except Exception as e:
        print(f" Error downloading {img_url}: {e}")
        return None

def save_metadata(metadata_list, metadata_dir, batch_name):
    """Lưu metadata vào file JSON"""
    try:
        metadata_file = os.path.join(metadata_dir, f"metadata_{batch_name}.json")
        
        # Đọc metadata hiện tại nếu có
        existing_data = []
        if os.path.exists(metadata_file):
            with open(metadata_file, 'r', encoding='utf-8') as f:
                existing_data = json.load(f)
        
        # Thêm metadata mới
        existing_data.extend(metadata_list)
        
        # Lưu file
        with open(metadata_file, 'w', encoding='utf-8') as f:
            json.dump(existing_data, f, ensure_ascii=False, indent=2)
        
        print(f"Saved metadata: {len(metadata_list)} images to {metadata_file}")
        
        # Upload metadata file lên Drive
        upload_file(metadata_file, f"metadata_{batch_name}.json")
        
        return True
        
    except Exception as e:
        print(f" Error saving metadata: {e}")
        return False

# ==================== KAFKA CONSUMER ====================
def create_consumer():
    """Tạo Kafka consumer với xử lý lỗi"""
    try:
        consumer = KafkaConsumer(*TOPICS, **KAFKA_CONFIG)
        print(" Kafka consumer created successfully")
        print(f" Listening to topics: {TOPICS}")
        return consumer
    except Exception as e:
        print(f" Failed to create Kafka consumer: {e}")
        return None

def process_message(data, topic):
    """Xử lý message từ Kafka"""
    if not data:
        return 0
        
    source = data.get("source", "unknown")
    product_name = data.get("title") or data.get("name") or "product"
    
    # Tạo tên an toàn cho file
    safe_name = "".join(c for c in product_name if c.isalnum() or c in (' ', '-', '_')).rstrip()[:30]
    safe_name = safe_name.replace(' ', '_')
    
    # Tạo cấu trúc thư mục
    source_dir, images_dir, metadata_dir = ensure_directory_structure(source)
    
    metadata_list = []
    downloaded_count = 0
    
    # Xử lý ảnh thumbnail
    if "image_url" in data and data["image_url"]:
        filename_base = f"{safe_name}_thumb_{hashlib.md5(data['image_url'].encode()).hexdigest()[:8]}"
        metadata = download_and_process_image(data["image_url"], images_dir, filename_base, source)
        if metadata:
            metadata_list.append(metadata)
            downloaded_count += 1
            
            # Upload ảnh lên Drive
            upload_file(metadata["local_path"], metadata["filename"])
    
    # Xử lý ảnh chi tiết
    if "detail_images" in data and isinstance(data["detail_images"], list):
        for idx, img_data in enumerate(data["detail_images"]):
            if isinstance(img_data, dict):
                img_url = img_data.get("url")
            else:
                img_url = img_data
                
            if img_url:
                filename_base = f"{safe_name}_detail_{idx+1}_{hashlib.md5(img_url.encode()).hexdigest()[:8]}"
                metadata = download_and_process_image(img_url, images_dir, filename_base, source)
                if metadata:
                    metadata_list.append(metadata)
                    downloaded_count += 1
                    
                    # Upload ảnh lên Drive
                    upload_file(metadata["local_path"], metadata["filename"])
    
    # Lưu metadata nếu có ảnh mới
    if metadata_list:
        batch_name = f"{source}_{int(time.time())}"
        save_metadata(metadata_list, metadata_dir, batch_name)
    
    return downloaded_count

# ==================== MAIN LOOP ====================
def main():
    consumer = create_consumer()
    if not consumer:
        return
        
    print(" Starting image processing consumer...")
    total_processed = 0
    total_images = 0
    
    try:
        for message in consumer:
            try:
                data = message.value
                topic = message.topic
                
                print(f"\n📥 Received message from {topic}")
                
                # Xử lý message
                image_count = process_message(data, topic)
                total_processed += 1
                total_images += image_count
                
                print(f" Stats: Messages: {total_processed}, Images: {total_images}")
                
                # Upload toàn bộ thư mục sau mỗi 10 messages
                if total_processed % 10 == 0:
                    print(" Syncing entire directory to Google Drive...")
                    upload_directory(BASE_DATA_DIR)
                
            except json.JSONDecodeError as e:
                print(f" JSON decode error: {e}")
            except Exception as e:
                print(f" Error processing message: {e}")
                
    except KeyboardInterrupt:
        print(f"\n⏹ Stopping consumer...")
        print(f" Final stats: Messages: {total_processed}, Images: {total_images}")
    finally:
        # Upload toàn bộ thư mục cuối cùng
        print(" Final sync to Google Drive...")
        upload_directory(BASE_DATA_DIR)
        consumer.close()

if __name__ == "__main__":
    main()